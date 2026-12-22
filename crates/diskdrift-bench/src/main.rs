use anyhow::Result;
use clap::{Parser, Subcommand};
use diskdrift_diff::DiffConfig;
use diskdrift_platform::usn_incremental::query_current_usn_cursor;
use diskdrift_platform::{default_scanner, probe_usn_journal, volume_fs_type, ScanConfig, ScanControl};
use diskdrift_store::FsStore;
use std::path::PathBuf;
use std::time::Instant;

#[derive(Parser)]
#[command(name = "diskdrift-bench", about = "DiskDrift filesystem scanner, 4-tier diff & SQLite SCD2 CLI")]
struct Cli {
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Scan a drive/directory, commit a snapshot, and materialize change_events
    Scan {
        /// Root path to scan (e.g. C:\ or D:\Projects)
        root: PathBuf,
        /// SQLite database path
        #[arg(long, default_value = "diskdrift_bench.db")]
        db: PathBuf,
        /// Parallel worker threads
        #[arg(long, default_value_t = 4)]
        threads: usize,
        /// Enable optional partial BLAKE3 verification for ambiguous move collisions
        #[arg(long, default_value_t = false)]
        verify_hash: bool,
    },
    /// Run delta-only comparison between two arbitrary snapshot sequence numbers
    Diff {
        #[arg(long, default_value = "diskdrift_bench.db")]
        db: PathBuf,
        #[arg(long, default_value_t = 1)]
        volume_id: i64,
        #[arg(long)]
        a: i64,
        #[arg(long)]
        b: i64,
        #[arg(long, default_value_t = 25)]
        limit: i64,
    },
    /// Inspect materialized change_events and category growth for a snapshot
    Changes {
        #[arg(long, default_value = "diskdrift_bench.db")]
        db: PathBuf,
        #[arg(long)]
        snap_id: i64,
        #[arg(long)]
        change_type: Option<String>,
        #[arg(long, default_value_t = 0)]
        min_bytes: i64,
        #[arg(long, default_value_t = 25)]
        limit: i64,
    },
    /// Probe NTFS USN Change Journal metadata and read speed (Windows Admin)
    UsnProbe {
        /// Drive letter (e.g. C)
        drive: char,
        #[arg(long, default_value_t = 50_000)]
        max_records: usize,
    },
}

fn drive_letter_of_root(root: &std::path::Path) -> Option<char> {
    diskdrift_platform::drive_letter_of_path(&root.to_string_lossy())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Command::Scan {
            root,
            db,
            threads,
            verify_hash,
        } => {
            let (mut store, recovery) = FsStore::open(&db)?;
            if recovery.aborted_snapshots > 0 || recovery.staging_rows_cleared > 0 {
                println!(
                    "Startup crash recovery: marked {} interrupted snapshot(s) ABORTED, cleared {} staging rows.",
                    recovery.aborted_snapshots, recovery.staging_rows_cleared
                );
            }

            let db_abs = std::fs::canonicalize(&db).unwrap_or_else(|_| {
                if db.is_absolute() {
                    db.clone()
                } else {
                    std::env::current_dir()
                        .map(|cwd| cwd.join(&db))
                        .unwrap_or_else(|_| db.clone())
                }
            });
            let db_clean = diskdrift_platform::strip_extended_prefix(&db_abs.to_string_lossy()).into_owned();
            let scanner = default_scanner();
            let control = ScanControl::new();
            let config = ScanConfig {
                worker_threads: threads,
                exclude_paths: vec![
                    db_clean.clone(),
                    format!("{}-wal", db_clean),
                    format!("{}-shm", db_clean),
                ],
            };

            let norm_root_str = diskdrift_platform::normalize_user_scan_root(&root.to_string_lossy());
            let norm_root = std::path::PathBuf::from(&norm_root_str);
            let pre_cursor = if norm_root_str.len() == 3 {
                drive_letter_of_root(&norm_root).and_then(query_current_usn_cursor)
            } else {
                None
            };

            println!("Scanning {:?} with {} worker threads...", norm_root, threads);
            let output = scanner.scan_root(&norm_root, &config, &control)?;
            let stats = &output.stats;
            let total_items = stats.files_scanned + stats.dirs_scanned;
            let rate = total_items as f64 / stats.elapsed.as_secs_f64().max(1e-6);

            println!(
                "Scan complete in {:.2}s: {} files, {} dirs ({:.0} items/sec), {} access denied, {} reparse skipped, {} cloud placeholders, {} compressed/sparse checked",
                stats.elapsed.as_secs_f64(),
                stats.files_scanned,
                stats.dirs_scanned,
                rate,
                stats.access_denied,
                stats.reparse_skipped,
                stats.cloud_placeholders,
                stats.compressed_or_sparse_checked
            );

            let diff_cfg = DiffConfig {
                enable_partial_blake3: verify_hash,
                ..Default::default()
            };
            let db_start = Instant::now();
            let (vol_id, summary) = store.commit_full_snapshot_for_mount(
                &norm_root.to_string_lossy(),
                &volume_fs_type(&norm_root),
                0,
                &output,
                &diff_cfg,
                pre_cursor,
            )?;
            let _ = vol_id;
            let db_elapsed = db_start.elapsed();
            let db_rate = output.entries.len() as f64 / db_elapsed.as_secs_f64().max(1e-6);

            println!(
                "SQLite commit (snap_id={}, seq={}) in {:.2}s ({:.0} entries/sec) | {} change_events materialized",
                summary.snap_id,
                summary.snap_seq,
                db_elapsed.as_secs_f64(),
                db_rate,
                summary.change_events_materialized
            );
            println!(
                "Totals: logical {:.2} GiB | deduplicated alloc {:.2} GiB | hard-link groups: {} ({:.2} MiB saved) | partial dirs: {}",
                summary.total_logical_bytes as f64 / (1024.0 * 1024.0 * 1024.0),
                summary.total_alloc_bytes as f64 / (1024.0 * 1024.0 * 1024.0),
                summary.deduped_hardlink_files,
                summary.deduped_alloc_bytes_saved as f64 / (1024.0 * 1024.0),
                summary.partial_dirs_marked
            );
        }
        Command::Diff {
            db,
            volume_id,
            a,
            b,
            limit,
        } => {
            let (a_seq, b_seq) = if a <= b { (a, b) } else { (b, a) };
            let (store, _) = FsStore::open(&db)?;
            let start = Instant::now();
            let rows = store.diff_snapshots(volume_id, a_seq, b_seq, limit)?;
            println!(
                "Delta diff (seq {} -> {}) returned {} rows in {:.2}ms:",
                a_seq,
                b_seq,
                rows.len(),
                start.elapsed().as_secs_f64() * 1000.0
            );
            for r in rows {
                println!(
                    "  [{:<17}] {:<4} {:>12} B | {:?} -> {:?}",
                    r.change_type,
                    if r.is_dir { "DIR" } else { "FILE" },
                    r.delta_alloc,
                    r.old_name,
                    r.new_name
                );
            }
        }
        Command::Changes {
            db,
            snap_id,
            change_type,
            min_bytes,
            limit,
        } => {
            let (store, _) = FsStore::open(&db)?;
            let rows = store.query_change_events(
                snap_id,
                change_type.as_deref(),
                min_bytes,
                limit,
                0,
            )?;
            println!("Materialized change_events for snap_id={} ({} shown):", snap_id, rows.len());
            for r in rows {
                println!(
                    "  [{:<17} {:<13}] {:<4} {:>12} B | {:?} -> {:?}",
                    r.change_type,
                    r.confidence,
                    if r.is_dir { "DIR" } else { "FILE" },
                    r.delta_alloc,
                    r.old_name,
                    r.new_name
                );
            }
            let cats = store.storage_growth_by_category(snap_id)?;
            if !cats.is_empty() {
                println!("\nStorage growth by file category:");
                for c in cats {
                    println!(
                        "  {:<10} {:>6} events | net {:>12} B (+{} / -{})",
                        c.category, c.event_count, c.net_delta_alloc, c.added_alloc, c.removed_alloc
                    );
                }
            }
        }
        Command::UsnProbe { drive, max_records } => {
            let res = probe_usn_journal(drive, max_records)?;
            println!(
                "USN Journal on {}:\\ (ID={:#x}, max_size={} MiB)",
                res.drive_letter,
                res.journal_id,
                res.max_size_bytes / (1024 * 1024)
            );
            println!(
                "  first_usn={} | lowest_valid_usn={} | next_usn={}",
                res.first_usn, res.lowest_valid_usn, res.next_usn
            );
            println!(
                "  Read {} sample close records in {:.2}ms",
                res.sample_records_read,
                res.sample_elapsed.as_secs_f64() * 1000.0
            );
        }
    }
    Ok(())
}
