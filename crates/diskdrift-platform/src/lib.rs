pub mod usn_incremental;
use serde::Serialize;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

#[cfg(windows)]
pub mod windows_scan;

#[cfg(not(windows))]
pub mod fallback_scan;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct FileId128 {
    pub hi: i64,
    pub lo: i64,
}

#[derive(Debug, Clone)]
pub struct ScannedEntry {
    pub file_id: FileId128,
    pub parent_file_id: Option<FileId128>,
    pub name: String,
    pub is_dir: bool,
    pub logical_size: i64,
    pub alloc_size: i64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub attributes: u32,
    pub reparse_tag: u32,
    pub hard_link_count: u32,
    pub is_cloud_placeholder: bool,
}

#[derive(Debug, Clone)]
pub struct ScanErrorRecord {
    pub dir_file_id: Option<FileId128>,
    pub path: String,
    pub os_error_code: i32,
    pub message: String,
}

#[derive(Debug, Clone, Default)]
pub struct ScanStats {
    pub files_scanned: u64,
    pub dirs_scanned: u64,
    pub access_denied: u64,
    pub reparse_skipped: u64,
    pub cloud_placeholders: u64,
    pub compressed_or_sparse_checked: u64,
    pub total_logical_bytes: u64,
    pub total_alloc_bytes: u64,
    pub elapsed: Duration,
    /// Verified volume serial observed when scanning started (`None` on POSIX or unavailable).
    pub volume_serial: Option<u32>,
}

#[derive(Debug, Clone)]
pub struct ScanOutput {
    pub entries: Vec<ScannedEntry>,
    pub errors: Vec<ScanErrorRecord>,
    pub stats: ScanStats,
    pub cancelled: bool,
}

#[derive(Debug, Clone)]
pub struct ScanConfig {
    pub worker_threads: usize,
    pub exclude_paths: Vec<String>,
}

impl Default for ScanConfig {
    fn default() -> Self {
        Self {
            worker_threads: 4,
            exclude_paths: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScanProgressSnapshot {
    pub files_scanned: u64,
    pub dirs_scanned: u64,
    pub access_denied: u64,
    pub total_alloc_bytes: u64,
    pub current_dir: String,
    pub paused: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SystemDriveInfo {
    pub mount_point: String,
    pub label: String,
    pub fs_type: String,
    pub drive_kind: String,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub used_bytes: u64,
}

#[derive(Default)]
pub struct ScanControl {
    cancelled: AtomicBool,
    paused: Mutex<bool>,
    pause_cv: Condvar,
    files_scanned: AtomicU64,
    dirs_scanned: AtomicU64,
    access_denied: AtomicU64,
    total_alloc_bytes: AtomicU64,
    current_dir: Mutex<String>,
}

impl ScanControl {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        let mut p = self.paused.lock().unwrap();
        *p = false;
        self.pause_cv.notify_all();
    }

    pub fn pause(&self) {
        let mut p = self.paused.lock().unwrap();
        *p = true;
    }

    pub fn resume(&self) {
        let mut p = self.paused.lock().unwrap();
        *p = false;
        self.pause_cv.notify_all();
    }

    pub fn is_paused(&self) -> bool {
        *self.paused.lock().unwrap()
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub fn wait_if_paused_or_cancelled(&self) -> bool {
        if self.is_cancelled() {
            return true;
        }
        let mut p = self.paused.lock().unwrap();
        while *p && !self.is_cancelled() {
            p = self.pause_cv.wait(p).unwrap();
        }
        self.is_cancelled()
    }

    pub fn add_progress(&self, files: u64, dirs: u64, denied: u64, alloc_bytes: u64) {
        if files > 0 {
            self.files_scanned.fetch_add(files, Ordering::Relaxed);
        }
        if dirs > 0 {
            self.dirs_scanned.fetch_add(dirs, Ordering::Relaxed);
        }
        if denied > 0 {
            self.access_denied.fetch_add(denied, Ordering::Relaxed);
        }
        if alloc_bytes > 0 {
            self.total_alloc_bytes.fetch_add(alloc_bytes, Ordering::Relaxed);
        }
    }

    pub fn try_set_current_dir(&self, path: &Path) {
        if let Ok(mut guard) = self.current_dir.try_lock() {
            *guard = path.to_string_lossy().into_owned();
        }
    }

    pub fn progress_snapshot(&self) -> ScanProgressSnapshot {
        let paused = *self.paused.lock().unwrap();
        let current_dir = self.current_dir.lock().unwrap().clone();
        ScanProgressSnapshot {
            files_scanned: self.files_scanned.load(Ordering::Relaxed),
            dirs_scanned: self.dirs_scanned.load(Ordering::Relaxed),
            access_denied: self.access_denied.load(Ordering::Relaxed),
            total_alloc_bytes: self.total_alloc_bytes.load(Ordering::Relaxed),
            current_dir,
            paused,
        }
    }
}

#[derive(Debug, Clone)]
pub struct UsnProbeResult {
    pub drive_letter: char,
    pub journal_id: u64,
    pub first_usn: i64,
    pub next_usn: i64,
    pub lowest_valid_usn: i64,
    pub max_size_bytes: u64,
    pub sample_records_read: usize,
    pub sample_elapsed: Duration,
}

pub trait VolumeScanner {
    fn scan_root(
        &self,
        root: &Path,
        config: &ScanConfig,
        control: &ScanControl,
    ) -> anyhow::Result<ScanOutput>;
}

pub fn default_scanner() -> Box<dyn VolumeScanner> {
    #[cfg(windows)]
    {
        Box::new(windows_scan::Win32FileIdScanner)
    }
    #[cfg(not(windows))]
    {
        Box::new(fallback_scan::PortableFsScanner)
    }
}

#[cfg(windows)]
pub fn list_system_drives() -> Vec<SystemDriveInfo> {
    windows_scan::list_system_drives()
}

/// Drive enumeration is only implemented on Windows; other platforms scan a path chosen by the user.
#[cfg(not(windows))]
pub fn list_system_drives() -> Vec<SystemDriveInfo> {
    Vec::new()
}

/// File system name stored when the real one cannot be determined.
pub const UNKNOWN_FS_TYPE: &str = "Unknown";

/// Returns the file system name (such as `NTFS` or `exFAT`) of the volume containing `path`,
/// or `UNKNOWN_FS_TYPE` if it cannot be determined. Accepts subfolders, mounted folders,
/// UNC paths and paths longer than `MAX_PATH`.
#[cfg(windows)]
pub fn volume_fs_type(path: &Path) -> String {
    windows_scan::query_volume_fs_type(path).unwrap_or_else(|| UNKNOWN_FS_TYPE.to_string())
}

/// File system lookup is only implemented on Windows.
#[cfg(not(windows))]
pub fn volume_fs_type(_path: &Path) -> String {
    UNKNOWN_FS_TYPE.to_string()
}

#[cfg(windows)]
pub fn probe_usn_journal(drive_letter: char, max_sample: usize) -> anyhow::Result<UsnProbeResult> {
    windows_scan::probe_usn_journal(drive_letter, max_sample)
}

#[cfg(not(windows))]
pub fn probe_usn_journal(_drive_letter: char, _max_sample: usize) -> anyhow::Result<UsnProbeResult> {
    anyhow::bail!("NTFS USN Journal probing is only supported on Windows 10/11.")
}

/// Strips extended-length `\\?\` prefix ONLY for drive-letter paths (`\\?\X:` / `\\?\X:\...`)
/// and converts `\\?\UNC\server\share` to `\\server\share`. Preserves `\\?\Volume{GUID}\` and
/// `\\?\GLOBALROOT\...` intact. Uses UTF-8-safe `.get(..8)` slicing so multi-byte strings never panic.
pub fn strip_extended_prefix(s: &str) -> std::borrow::Cow<'_, str> {
    if s.get(..8).is_some_and(|p| p.eq_ignore_ascii_case("\\\\?\\unc\\")) {
        return std::borrow::Cow::Owned(format!("\\\\{}", &s[8..]));
    }
    if let Some(rest) = s.strip_prefix("\\\\?\\") {
        let rb = rest.as_bytes();
        let is_drive_path = rb.len() >= 2
            && rb[0].is_ascii_alphabetic()
            && rb[1] == b':'
            && (rb.len() == 2 || matches!(rb.get(2), Some(b'\\') | Some(b'/')));
        if is_drive_path {
            return std::borrow::Cow::Borrowed(rest);
        }
    }
    std::borrow::Cow::Borrowed(s)
}

fn is_volume_guid_root(s: &str) -> bool {
    s.get(..10)
        .is_some_and(|p| p.eq_ignore_ascii_case("\\\\?\\volume"))
        && s.contains('{')
        && s.contains('}')
}

fn is_globalroot_volume_root(s: &str) -> bool {
    if !s
        .get(..22)
        .is_some_and(|p| p.eq_ignore_ascii_case("\\\\?\\globalroot\\device\\"))
    {
        return false;
    }
    let tail = s[22..].trim_end_matches(['\\', '/']);
    if !tail
        .get(..14)
        .is_some_and(|p| p.eq_ignore_ascii_case("harddiskvolume"))
    {
        return false;
    }
    let digits = &tail[14..];
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

/// Snapshot of an open file handle's identity and timestamps for race-free hash validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenFileIdentity {
    pub file_id: Option<FileId128>,
    pub len: i64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
}

/// Queries the open file handle's filesystem identity, byte length, and timestamps without
/// re-resolving its path.
#[cfg(windows)]
pub fn query_open_file_identity(file: &std::fs::File) -> std::io::Result<OpenFileIdentity> {
    use std::os::windows::io::AsRawHandle;
    let meta = file.metadata()?;
    let handle = windows::Win32::Foundation::HANDLE(file.as_raw_handle() as _);
    let (file_id, mtime_ns, ctime_ns) = unsafe { windows_scan::query_open_file_times_and_id(handle) };
    Ok(OpenFileIdentity {
        file_id,
        len: i64::try_from(meta.len()).unwrap_or(i64::MAX),
        mtime_ns,
        ctime_ns,
    })
}

/// Queries the open file handle's filesystem identity, byte length, and timestamps without
/// re-resolving its path.
#[cfg(not(windows))]
pub fn query_open_file_identity(file: &std::fs::File) -> std::io::Result<OpenFileIdentity> {
    let meta = file.metadata()?;
    #[cfg(unix)]
    let (file_id, mtime_ns) = {
        use std::os::unix::fs::MetadataExt;
        (
            Some(FileId128 {
                hi: meta.dev() as i64,
                lo: meta.ino() as i64,
            }),
            meta.mtime()
                .saturating_mul(1_000_000_000)
                .saturating_add(meta.mtime_nsec()),
        )
    };
    #[cfg(not(unix))]
    let (file_id, mtime_ns) = {
        let m = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        (None, m)
    };
    let ctime_ns = meta
        .created()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
        .unwrap_or(0);
    Ok(OpenFileIdentity {
        file_id,
        len: i64::try_from(meta.len()).unwrap_or(i64::MAX),
        mtime_ns,
        ctime_ns,
    })
}

/// Queries the OS hard-link count for an existing path without altering file contents.
/// Returns `None` if metadata cannot be retrieved (e.g. missing or synthetic path).
#[cfg(windows)]
pub fn query_path_link_count(path: &Path) -> Option<u32> {
    windows_scan::query_path_link_count(path)
}

/// Queries the OS hard-link count for an existing path without following symlinks.
#[cfg(not(windows))]
pub fn query_path_link_count(path: &Path) -> Option<u32> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        std::fs::symlink_metadata(path)
            .ok()
            .map(|m| m.nlink().max(1) as u32)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

/// Metadata identifying a volume/filesystem on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeIdentity {
    /// Persistent Windows volume GUID path (e.g. `\\?\Volume{...}\`), when available.
    pub volume_guid_name: Option<String>,
    /// Filesystem serial number reported by the OS (0 if unavailable).
    pub serial: u32,
    /// Filesystem name (e.g. `NTFS`, `exFAT`, or `UNKNOWN_FS_TYPE`).
    pub fs_type: String,
}

/// Queries the volume GUID name, serial number, and filesystem type containing `path`.
#[cfg(windows)]
pub fn query_volume_identity(path: &Path) -> VolumeIdentity {
    windows_scan::query_volume_identity(path)
}

/// Volume identity lookup is only implemented on Windows.
#[cfg(not(windows))]
pub fn query_volume_identity(_path: &Path) -> VolumeIdentity {
    VolumeIdentity {
        volume_guid_name: None,
        serial: 0,
        fs_type: UNKNOWN_FS_TYPE.to_string(),
    }
}

/// Resolves `.` and `..` segments in an ordinary Windows drive or UNC path without
/// touching device namespaces (`\\.\`, `\\./`), `\\?\Volume{...}`, or `\\?\GLOBALROOT\...`.
/// Preserves leading/trailing whitespace in path components untouched.
pub fn normalize_lexical_windows(path: &str) -> String {
    if path.starts_with("\\\\.\\")
        || path.starts_with("\\\\./")
        || is_volume_guid_root(path)
        || path
            .get(..14)
            .is_some_and(|p| p.eq_ignore_ascii_case("\\\\?\\globalroot"))
    {
        return path.to_string();
    }

    let (prefix_ext, body) = if path
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case("\\\\?\\unc\\"))
    {
        ("\\\\?\\UNC\\", format!("\\\\{}", &path[8..]))
    } else if let Some(rest) = path.strip_prefix("\\\\?\\") {
        let rb = rest.as_bytes();
        if rb.len() >= 2 && rb[0].is_ascii_alphabetic() && rb[1] == b':' {
            ("\\\\?\\", rest.to_string())
        } else {
            return path.to_string();
        }
    } else {
        ("", path.to_string())
    };

    let slash_norm = body.replace('/', "\\");
    let trailing_slash = slash_norm.ends_with('\\');
    if let Some(unc_rest) = slash_norm.strip_prefix("\\\\") {
        let mut parts = unc_rest.split('\\').filter(|s| !s.is_empty());
        let Some(server) = parts.next() else {
            return path.to_string();
        };
        let Some(share) = parts.next() else {
            return path.to_string();
        };
        let mut stack: Vec<&str> = Vec::new();
        for seg in parts {
            match seg {
                "." => {}
                ".." => {
                    stack.pop();
                }
                s => stack.push(s),
            }
        }
        let base = if prefix_ext.is_empty() {
            format!("\\\\{}\\{}", server, share)
        } else {
            format!("{}{}\\{}", prefix_ext, server, share)
        };
        let mut out = if stack.is_empty() {
            base
        } else {
            format!("{}\\{}", base, stack.join("\\"))
        };
        if trailing_slash && !out.ends_with('\\') {
            out.push('\\');
        }
        out
    } else {
        let b = slash_norm.as_bytes();
        if b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':' && b[2] == b'\\' {
            let mut stack: Vec<&str> = Vec::new();
            for seg in slash_norm[3..].split('\\').filter(|s| !s.is_empty()) {
                match seg {
                    "." => {}
                    ".." => {
                        stack.pop();
                    }
                    s => stack.push(s),
                }
            }
            let mut out = if stack.is_empty() {
                format!("{}{}\\", prefix_ext, &slash_norm[..2])
            } else {
                format!("{}{}\\{}", prefix_ext, &slash_norm[..2], stack.join("\\"))
            };
            if trailing_slash && !out.ends_with('\\') {
                out.push('\\');
            }
            out
        } else {
            path.to_string()
        }
    }
}

/// Resolves `.` and `..` segments in a POSIX path while preserving a leading `/`.
pub fn normalize_lexical_posix(path: &str) -> String {
    if !path.starts_with('/') {
        return path.to_string();
    }
    let mut stack: Vec<&str> = Vec::new();
    for seg in path.split('/').filter(|s| !s.is_empty()) {
        match seg {
            "." => {}
            ".." => {
                stack.pop();
            }
            s => stack.push(s),
        }
    }
    if stack.is_empty() {
        "/".to_string()
    } else {
        format!("/{}", stack.join("/"))
    }
}

/// Converts a plain Windows path to an extended-length `\\?\` path when needed
/// to bypass Win32 `MAX_PATH` (260-char) limits. Preserves `\\.\` / `\\./` device
/// namespace paths untouched, resolves `.`/`..` components before prepending `\\?\`,
/// avoids lossy reconstruction when no rewrite is needed, and normalizes `/` -> `\`.
pub fn to_win32_long_path(path: &Path) -> std::path::PathBuf {
    let raw = path.to_string_lossy();
    // Device namespace paths (`\\.\PhysicalDrive0`, `\\.\C:`, `\\./...`) must never be rewritten.
    if raw.starts_with("\\\\.\\") || raw.starts_with("\\\\./") {
        return path.to_path_buf();
    }
    let lexical = normalize_lexical_windows(&raw);
    if lexical != raw && !lexical.starts_with("\\\\?\\") && lexical.len() < 248 {
        // Check if lexical normalization removed dots/slashes that need to be preserved cleanly
    }
    if lexical
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case("\\\\?\\unc\\"))
    {
        let rest = &lexical[8..];
        if raw.starts_with("\\\\?\\UNC\\") && !rest.contains('/') && lexical == raw {
            return path.to_path_buf();
        }
        return std::path::PathBuf::from(format!("\\\\?\\UNC\\{}", rest.replace('/', "\\")));
    }
    if lexical.starts_with("\\\\?\\") {
        if lexical == raw {
            return path.to_path_buf();
        }
        return std::path::PathBuf::from(lexical);
    }
    if let Some(rest) = lexical.strip_prefix("\\\\") {
        if lexical.len() < 248 && !rest.contains('/') && lexical == raw {
            return path.to_path_buf();
        }
        let norm_rest = rest.replace('/', "\\");
        if lexical.len() >= 248 {
            return std::path::PathBuf::from(format!("\\\\?\\UNC\\{}", norm_rest));
        }
        return std::path::PathBuf::from(format!("\\\\{}", norm_rest));
    }
    if lexical.len() < 248 {
        if lexical == raw {
            return path.to_path_buf();
        }
        return std::path::PathBuf::from(lexical);
    }
    if lexical.len() >= 3
        && lexical.as_bytes()[0].is_ascii_alphabetic()
        && lexical.as_bytes()[1] == b':'
        && matches!(lexical.as_bytes()[2], b'\\' | b'/')
    {
        std::path::PathBuf::from(format!("\\\\?\\{}", lexical.replace('/', "\\")))
    } else {
        path.to_path_buf()
    }
}

/// Normalizes a scan root string:
/// - `\\?\C:\`, `\\?\c:`, `c:/`, `C:` -> `C:\`
/// - Resolves `.` and `..` segments in ordinary drive and UNC paths
/// - `\\?\UNC\server\share\dir\` -> `\\server\share\dir`
/// - `\\?\Volume{GUID}` / `\\?\Volume{GUID}\` -> preserves mandatory trailing `\`
/// - `\\?\GLOBALROOT\Device\HarddiskVolume1\` -> preserves mandatory trailing `\`
pub fn normalize_root_path(root: &str) -> String {
    let stripped = strip_extended_prefix(root.trim());
    let lexical = normalize_lexical_windows(stripped.trim());
    let trimmed = lexical.trim();
    let bytes = trimmed.as_bytes();
    if bytes.len() == 2 && bytes[1] == b':' && bytes[0].is_ascii_alphabetic() {
        return format!("{}\\", trimmed.to_ascii_uppercase());
    }
    if bytes.len() == 3 && bytes[1] == b':' && (bytes[2] == b'\\' || bytes[2] == b'/') {
        return format!("{}:\\", (bytes[0] as char).to_ascii_uppercase());
    }
    if is_volume_guid_root(trimmed) {
        let no_tail = trimmed.trim_end_matches(['\\', '/']);
        // Only append trailing backslash for the volume root itself (no subpath after `}`)
        if no_tail.ends_with('}') {
            return format!("{}\\", no_tail);
        }
        return no_tail.to_string();
    }
    if is_globalroot_volume_root(trimmed) {
        return format!("{}\\", trimmed.trim_end_matches(['\\', '/']));
    }
    let clean = trimmed.trim_end_matches(['\\', '/']);
    let out = if clean.is_empty() {
        trimmed.to_string()
    } else {
        clean.to_string()
    };
    #[cfg(not(windows))]
    if out.starts_with('/') {
        return normalize_lexical_posix(&out);
    }
    out
}

/// Resolves a user-supplied root path to a normalized absolute path when it is relative
/// (e.g. `.` or `.\sub`), while preserving drive-letter shorthands like `D:` -> `D:\`.
pub fn normalize_user_scan_root(root: &str) -> String {
    let trimmed = root.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let bytes = trimmed.as_bytes();
    let is_drive_only = bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':';
    if !is_drive_only && Path::new(trimmed).is_relative() {
        if let Ok(abs) = std::path::absolute(trimmed) {
            return normalize_root_path(&abs.to_string_lossy());
        }
    }
    normalize_root_path(trimmed)
}

/// Returns the uppercase ASCII drive letter if `root` refers to a drive-letter path
/// (including `\\?\X:\...`), or `None` for UNC, Volume GUID, GLOBALROOT, or relative paths.
pub fn drive_letter_of_path(root: &str) -> Option<char> {
    let stripped = strip_extended_prefix(root.trim());
    let bytes = stripped.as_bytes();
    if bytes.len() >= 2
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && (bytes.len() == 2 || matches!(bytes.get(2), Some(b'\\') | Some(b'/')))
    {
        Some((bytes[0] as char).to_ascii_uppercase())
    } else {
        None
    }
}

/// 1-to-1 Unicode case folding for Windows paths (`Ü` -> `ü`, `É` -> `é`, `Σ`/`ς` -> `σ`,
/// `ẞ` -> `ß`) without expanding `ß` into `"ss"`.
pub fn unicode_fold_path(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        let mut upper = c.to_uppercase();
        if let (Some(u), None) = (upper.next(), upper.next()) {
            for l in u.to_lowercase() {
                out.push(l);
            }
        } else {
            for l in c.to_lowercase() {
                out.push(l);
            }
        }
    }
    out
}

pub fn normalize_exclude_path_windows(ex: &str) -> String {
    let stripped = strip_extended_prefix(ex.trim());
    let norm = normalize_lexical_windows(&stripped).replace('/', "\\");
    unicode_fold_path(norm.trim_end_matches('\\'))
}

pub fn normalize_match_path_windows(path: &str) -> String {
    let stripped = strip_extended_prefix(path);
    let norm = normalize_lexical_windows(&stripped).replace('/', "\\");
    unicode_fold_path(&norm)
}

pub fn normalize_exclude_path_posix(ex: &str) -> String {
    let trimmed = ex.trim();
    if trimmed.starts_with('/') {
        return normalize_lexical_posix(trimmed);
    }
    trimmed.trim_end_matches('/').to_string()
}

pub fn normalize_match_path_posix(path: &str) -> String {
    if path.starts_with('/') {
        return normalize_lexical_posix(path);
    }
    path.to_string()
}

pub fn is_path_excluded_windows(path: &str, excludes_norm: &[String]) -> bool {
    let norm = normalize_match_path_windows(path);
    excludes_norm.iter().any(|ex| {
        !ex.is_empty()
            && (norm == *ex
                || (norm.starts_with(ex.as_str())
                    && matches!(norm.as_bytes().get(ex.len()), Some(b'\\'))))
    })
}

pub fn is_path_excluded_posix(path: &str, excludes_norm: &[String]) -> bool {
    let norm = normalize_match_path_posix(path);
    excludes_norm.iter().any(|ex| {
        if ex.is_empty() {
            return false;
        }
        if ex == "/" {
            return norm.starts_with('/');
        }
        norm == *ex
            || (norm.starts_with(ex.as_str())
                && matches!(norm.as_bytes().get(ex.len()), Some(b'/')))
    })
}

pub fn normalize_exclude_path(ex: &str) -> String {
    #[cfg(windows)]
    {
        normalize_exclude_path_windows(ex)
    }
    #[cfg(not(windows))]
    {
        normalize_exclude_path_posix(ex)
    }
}

pub fn normalize_match_path(path: &str) -> String {
    #[cfg(windows)]
    {
        normalize_match_path_windows(path)
    }
    #[cfg(not(windows))]
    {
        normalize_match_path_posix(path)
    }
}

pub fn is_path_excluded_normalized(path: &str, excludes_norm: &[String]) -> bool {
    #[cfg(windows)]
    {
        is_path_excluded_windows(path, excludes_norm)
    }
    #[cfg(not(windows))]
    {
        is_path_excluded_posix(path, excludes_norm)
    }
}

pub fn has_child_exclude_posix(path: &str, excludes_norm: &[String]) -> bool {
    let norm = normalize_match_path_posix(path);
    if norm.is_empty() {
        return false;
    }
    let prefix = norm.trim_end_matches('/');
    excludes_norm.iter().any(|ex| {
        if norm.starts_with('/') && prefix.is_empty() {
            ex.starts_with('/') && ex.len() > 1
        } else {
            ex.starts_with(prefix) && matches!(ex.as_bytes().get(prefix.len()), Some(b'/'))
        }
    })
}

pub fn has_child_exclude_windows(path: &str, excludes_norm: &[String]) -> bool {
    let norm = normalize_match_path_windows(path);
    if norm.is_empty() {
        return false;
    }
    let prefix = norm.trim_end_matches('\\');
    excludes_norm.iter().any(|ex| {
        if ex.is_empty() {
            return false;
        }
        if norm.starts_with('\\') && prefix.is_empty() {
            ex.starts_with('\\') && ex.len() > 1
        } else {
            ex.starts_with(prefix) && matches!(ex.as_bytes().get(prefix.len()), Some(b'\\'))
        }
    })
}

pub fn has_child_exclude_normalized(path: &str, excludes_norm: &[String]) -> bool {
    #[cfg(windows)]
    {
        has_child_exclude_windows(path, excludes_norm)
    }
    #[cfg(not(windows))]
    {
        has_child_exclude_posix(path, excludes_norm)
    }
}

#[cfg(test)]
mod path_helper_tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn strip_and_normalize_handle_drive_unc_volume_guid_globalroot_and_utf8() {
        assert_eq!(normalize_root_path("\\\\?\\C:\\"), "C:\\");
        assert_eq!(normalize_root_path("\\\\?\\c:"), "C:\\");
        assert_eq!(normalize_root_path("\\\\?\\c:/"), "C:\\");
        assert_eq!(normalize_root_path("\\\\?\\E:\\Projects\\"), "E:\\Projects");
        assert_eq!(
            normalize_root_path("\\\\?\\UNC\\server\\share\\path\\"),
            "\\\\server\\share\\path"
        );
        assert_eq!(
            normalize_root_path("\\\\?\\Volume{12345678-1234-1234-1234-1234567890ab}\\"),
            "\\\\?\\Volume{12345678-1234-1234-1234-1234567890ab}\\"
        );
        assert_eq!(
            normalize_root_path("\\\\?\\Volume{12345678-1234-1234-1234-1234567890ab}"),
            "\\\\?\\Volume{12345678-1234-1234-1234-1234567890ab}\\"
        );
        assert_eq!(
            normalize_root_path("\\\\?\\GLOBALROOT\\Device\\HarddiskVolume1\\"),
            "\\\\?\\GLOBALROOT\\Device\\HarddiskVolume1\\"
        );
        assert_eq!(
            normalize_root_path("\\\\?\\GLOBALROOT\\Device\\HarddiskVolume1"),
            "\\\\?\\GLOBALROOT\\Device\\HarddiskVolume1\\"
        );
        assert_eq!(
            normalize_root_path("\\\\?\\GLOBALROOT\\Device\\HarddiskVolume1\\data\\"),
            "\\\\?\\GLOBALROOT\\Device\\HarddiskVolume1\\data"
        );
        let deep = format!("C:\\{}", "a\\".repeat(140));
        let long_p = to_win32_long_path(Path::new(&deep));
        assert!(long_p.to_string_lossy().starts_with("\\\\?\\C:\\"));
        let deep_unc = format!("\\\\srv\\share\\{}", "b\\".repeat(140));
        let long_unc = to_win32_long_path(Path::new(&deep_unc));
        assert!(long_unc.to_string_lossy().starts_with("\\\\?\\UNC\\srv\\share\\"));
        let short_p = Path::new("C:\\short");
        assert_eq!(to_win32_long_path(short_p), short_p);
        // Device namespace paths must remain untouched (both `\\.\` and `\\./`)
        let dev = Path::new("\\\\.\\PhysicalDrive0");
        assert_eq!(to_win32_long_path(dev), dev);
        let dev_fwd = Path::new("\\\\./PhysicalDrive0");
        assert_eq!(to_win32_long_path(dev_fwd), dev_fwd);
        let long_dev = format!("\\\\.\\{}", "x".repeat(260));
        assert_eq!(to_win32_long_path(Path::new(&long_dev)), PathBuf::from(&long_dev));
        let long_dev_fwd = format!("\\\\./{}", "x".repeat(260));
        assert_eq!(
            to_win32_long_path(Path::new(&long_dev_fwd)),
            PathBuf::from(&long_dev_fwd)
        );
        // Short / already-normalized UNC paths returned intact without lossy rewrite
        let unc_exact = Path::new("\\\\server\\share\\dir\\file");
        assert_eq!(to_win32_long_path(unc_exact), unc_exact);
        let ext_unc_exact = Path::new("\\\\?\\UNC\\server\\share\\file");
        assert_eq!(to_win32_long_path(ext_unc_exact), ext_unc_exact);
        // UNC forward-slash normalization
        assert_eq!(
            to_win32_long_path(Path::new("\\\\server/share/dir/file")),
            PathBuf::from("\\\\server\\share\\dir\\file")
        );
        assert_eq!(
            to_win32_long_path(Path::new("\\\\?\\UNC\\server/share")),
            PathBuf::from("\\\\?\\UNC\\server\\share")
        );
        assert_eq!(
            to_win32_long_path(Path::new("\\\\?\\unc\\server/share/a")),
            PathBuf::from("\\\\?\\UNC\\server\\share\\a")
        );
        let deep_unc_slash = format!("\\\\srv/share/{}", "b/".repeat(140));
        let long_unc_slash = to_win32_long_path(Path::new(&deep_unc_slash));
        assert!(long_unc_slash.to_string_lossy().starts_with("\\\\?\\UNC\\srv\\share\\"));
        assert!(!long_unc_slash.to_string_lossy().contains('/'));

        // POSIX case-sensitive exclusion matching, multi-slash root, and empty path guard
        let posix_ex = vec![normalize_exclude_path_posix("/tmp/Build/")];
        assert_eq!(posix_ex[0], "/tmp/Build");
        assert!(is_path_excluded_posix("/tmp/Build", &posix_ex));
        assert!(is_path_excluded_posix("/tmp/Build/out.o", &posix_ex));
        assert!(!is_path_excluded_posix("/tmp/build/out.o", &posix_ex));
        assert!(!is_path_excluded_posix("/tmp/Build2", &posix_ex));
        assert_eq!(normalize_exclude_path_posix("/"), "/");
        assert_eq!(normalize_exclude_path_posix("//"), "/");
        assert_eq!(normalize_exclude_path_posix("///"), "/");
        assert!(is_path_excluded_posix("/any", &[normalize_exclude_path_posix("///")]));
        assert!(!has_child_exclude_posix("", &posix_ex));
        assert!(!has_child_exclude_posix("   ", &posix_ex));
        assert!(has_child_exclude_posix("/", &posix_ex));
        assert!(has_child_exclude_posix("///", &posix_ex));
        assert!(has_child_exclude_posix("/tmp", &posix_ex));
        assert!(!has_child_exclude_posix("/var", &posix_ex));

        // Windows child-exclude empty/whitespace and root guards
        let win_ex = vec![
            normalize_exclude_path_windows("C:\\Caches\\DiskDrift"),
            normalize_exclude_path_windows("\\Leading\\Only"),
        ];
        assert!(!has_child_exclude_windows("", &win_ex));
        assert!(!has_child_exclude_windows("   ", &win_ex));
        assert!(has_child_exclude_windows("C:\\", &win_ex));
        assert!(has_child_exclude_windows("C:\\Caches", &win_ex));
        assert!(!has_child_exclude_windows("D:\\", &win_ex));
        assert!(has_child_exclude_windows("\\", &win_ex));
        assert!(has_child_exclude_windows("\\\\\\", &win_ex));
        assert!(!has_child_exclude_windows("\\", &[normalize_exclude_path_windows("C:\\Only")]));
        assert_eq!(
            strip_extended_prefix("\\\\?\\GLOBALROOT\\Device\\HarddiskVolume1"),
            "\\\\?\\GLOBALROOT\\Device\\HarddiskVolume1"
        );
        assert_eq!(
            strip_extended_prefix("\\\\?\\Volume{abcd}\\"),
            "\\\\?\\Volume{abcd}\\"
        );
        // Multi-byte UTF-8 where byte index 8 splits a codepoint (3+3+3 = 9 bytes) must NOT panic!
        let mb = "日本語ディレクトリ\\sub";
        assert_eq!(strip_extended_prefix(mb), mb);
        assert_eq!(normalize_root_path(mb), mb);

        assert_eq!(drive_letter_of_path("\\\\?\\C:\\"), Some('C'));
        assert_eq!(drive_letter_of_path("C:\\"), Some('C'));
        assert_eq!(drive_letter_of_path("\\\\?\\Volume{abcd}\\"), None);
        assert_eq!(drive_letter_of_path("\\\\?\\UNC\\server\\share"), None);
        assert_eq!(drive_letter_of_path("\\\\?\\GLOBALROOT\\Device\\X"), None);
        assert_eq!(normalize_user_scan_root("d:"), "D:\\");
        assert_eq!(normalize_user_scan_root(""), "");
        assert!(!Path::new(&normalize_user_scan_root(".")).is_relative());
        assert_eq!(
            normalize_root_path("C:\\Data\\..\\Cache\\DiskDrift\\"),
            "C:\\Cache\\DiskDrift"
        );
        assert_eq!(
            normalize_exclude_path_windows("C:\\Data\\..\\Cache\\DiskDrift"),
            "c:\\cache\\diskdrift"
        );
        assert!(is_path_excluded_windows(
            "C:\\Data\\..\\Cache\\DiskDrift\\diskdrift.db",
            &[normalize_exclude_path_windows("C:\\Cache\\DiskDrift")]
        ));
        // Filenames with trailing spaces must stay intact through to_win32_long_path!
        let trailing_space = Path::new("\\\\?\\E:\\test ");
        assert_eq!(to_win32_long_path(trailing_space), trailing_space);
        assert_eq!(normalize_match_path_windows("E:\\test "), "e:\\test ");

        // Non-ASCII Windows exclusion matching must fold Unicode characters (`Ümit` vs `ümit`, `CAFÉ` vs `café`).
        let unicode_ex = vec![
            normalize_exclude_path_windows("C:\\Users\\Ümit\\AppData\\Local\\DiskDrift\\"),
            normalize_exclude_path_windows("C:\\CAFÉ"),
        ];
        assert!(is_path_excluded_windows("c:\\users\\ümit\\appdata\\local\\diskdrift\\diskdrift.db", &unicode_ex));
        assert!(has_child_exclude_windows("c:\\users\\ümit\\appdata\\local", &unicode_ex));
        assert!(is_path_excluded_windows("C:\\café\\sub", &unicode_ex));
        assert!(!is_path_excluded_windows("C:\\Straße\\a", &[normalize_exclude_path_windows("C:\\strasse")]));
    }
}
