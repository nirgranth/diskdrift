# DiskDrift

**Track Windows disk space changes over time — compare snapshots to see exactly which folders, files, or file types grew, shrank, or moved.**

Repository: [`https://github.com/nirgranth/diskdrift`](https://github.com/nirgranth/diskdrift)  
Desktop Identifier: `com.diskdrift.desktop`

---

## Why DiskDrift?

One-shot, point-in-time disk scanners (such as WinDirStat or WizTree) tell you what is taking up space **right now**, but they cannot tell you **what changed**.

When a drive silently fills up over days or weeks, a single snapshot forces you to guess. DiskDrift keeps a compact, versioned history of your NTFS drives so you can answer:

- **Which folders grew or shrank** between any two snapshots?
- **Which specific files** were added, deleted, resized, renamed, or moved — not just path-diffed?
- **Which file types/categories** drove the net change (e.g., logs, temps, VHDX images, media, archives)?
- **What looks anomalous?** Sudden multi-gigabyte folder jumps, statistical rolling Z-score spikes, mass file-creation bursts, or oversized temp/log files.
- **Where did that file live before it disappeared?** Instant substring search across current or historical snapshots.
- **How much space is actually allocated on disk** (accounting for NTFS compression, sparse files, and hard links) vs. logical size?

Built with Rust, SQLite (SCD Type 2 + FTS5 trigram), Tauri v2, and React 19.

---

## Features

### 1. Parallel Windows NTFS Scanner (`diskdrift-platform`)

- Multi-threaded directory enumeration using native Windows APIs (`FileIdExtdDirectoryInfo`).
- Allocated size calculation via `GetCompressedFileSizeW` for accurate NTFS compression and sparse-file accounting.
- Cloud placeholder protection so online-only files are not recalled/downloaded during scans.
- Safe reparse-point handling and upward propagation of partial/access-denied status.
- Live progress streaming, pause, resume, and cancel via `ScanControl`.
- Drive enumeration (`list_system_drives`) and optional custom-folder scanning.
- NTFS USN Change Journal probing (`probe_usn_journal`) and delta reader (`read_usn_delta`).

> **USN Incremental Scan Status:** Delta reading, record coalescing, and incremental SQLite commit logic are implemented and wired in the backend (`start_scan` runs USN incremental catch-up when `force_full: false` is passed for a drive root with a saved cursor and fewer than 10 consecutive incrementals, automatically falling back to a full scan if the journal wrapped, changed ID, or lacks admin privileges). By default, desktop scans pass `force_full: true` for authoritative full snapshots. Use `diskdrift-bench usn-probe <DRIVE>` to test journal access on your machine.

### 2. Four-Tier Identity Resolution & Change Detection (`diskdrift-diff`)

Paths change whenever files are renamed or moved. DiskDrift tracks entities using a four-tier reconciliation engine:

1. **Exact `FileId128` matching** across paths.
2. **MFT slot-reuse protection** to avoid conflating unrelated files when NTFS reuses records.
3. **Heuristic matching** when exact identity cannot confirm a move/rename.
4. **Optional partial BLAKE3 verification** for ambiguous move collisions (`--verify-hash` in CLI; hashes non-placeholder files ≥ 1 MiB and persists `content_hash` in `entity_versions` when enabled).

Emits typed change events: `ADDED`, `DELETED`, `SIZE_INCREASED`, `SIZE_DECREASED`, `MODIFIED_META`, `RENAMED`, `MOVED`, and `RENAMED_AND_MOVED`, each tagged with confidence (`EXACT`, `HEURISTIC`, or `HASH_VERIFIED`).

### 3. Temporal SQLite Storage & Instant FTS5 Search (`diskdrift-store`)

Uses SQLite in WAL mode with `STRICT` tables and a **Slowly Changing Dimension Type 2 (SCD2)** schema (`entity_versions` with `valid_from_seq` / `valid_to_seq`), so unchanged entities are never duplicated across snapshots.

- Delta-only comparison between any two snapshot sequence numbers (`diff_snapshots`).
- Materialized `change_events` and per-category growth aggregation (`storage_growth_by_category`).
- Exact ancestor-union hard-link deduplication.
- Startup crash recovery that marks interrupted snapshots `ABORTED` and clears `scan_staging`.
- Snapshot deletion with version removal and orphaned-entity pruning (`delete_snapshot`).
- **External-content FTS5 trigram search** (`entity_name_fts`) for fast substring search across the current snapshot or all historical snapshots with zero duplicated filename strings, plus extension and minimum-size filters.
- Default database path: `%XDG_CACHE_HOME%\DiskDrift\diskdrift.db`, falling back to Tauri's app cache / local data directory if `XDG_CACHE_HOME` is unset.

### 4. Anomaly Detection & Exports (`diskdrift-analytics`)

**Four anomaly detection rules** evaluated per snapshot (`detect_anomalies`):

| Rule (`kind`) | Default Threshold | Severity | What It Flags |
|---|---|---|---|
| `SUDDEN_DIR_GROWTH` | ≥ 10 GiB single-snapshot delta | `CRITICAL` | Directories with large absolute growth in one snapshot |
| `ROLLING_ZSCORE_SPIKE` | Z-score ≥ 3.0 (min 4 prior snapshots, ≥ 100 MiB delta) | `WARNING` / `CRITICAL` (Z ≥ 5.0) | Directories spiking far above their historical mean |
| `FILE_BURST` | ≥ 5,000 `ADDED` files | `WARNING` | Sudden mass file-creation bursts |
| `LARGE_TEMP_FILE` | ≥ 500 MiB in `temp` category | `WARNING` | Unexpectedly large temporary, log, or dump files |

**Export formats** (relative filenames default to the user's Downloads folder, falling back to Documents / app data, and the UI displays the full saved path):

- **Change Report CSV** (`diskdrift_changes_snap<N>_<date>.csv`): RFC 4180 stream of materialized `change_events`.
- **Change Report JSON** (`diskdrift_report_snap<N>_<date>.json`): structured report bundling anomalies, category growth, and top change events (up to 10,000).
- **Full Snapshot Inventory CSV** (`diskdrift_inventory_snap<N>_<date>.csv`): streaming point-in-time inventory export with O(1) memory overhead.

*(The crate also includes a lightweight `ScanScheduler` helper for periodic scans; scheduling controls are not yet exposed in the desktop UI.)*

### 5. Desktop UI (`diskdrift-app` + `ui`)

Built with Tauri v2, React 19, TypeScript, Tailwind CSS, Vite, Apache ECharts, and TanStack Virtual:

| View / Control | Technology | Purpose |
|---|---|---|
| **Treemap & Heatmap** | Canvas 2D | Squarified disk-usage treemap and diverging change heatmap with drill-down breadcrumbs, Allocated/Logical toggle, and Absolute/% Delta toggle |
| **Historical Timeline** | Apache ECharts | Track total size & file counts across snapshots, pick any baseline/target comparison pair, and delete snapshots |
| **Change Explorer** | TanStack Virtual | Smoothly browse and filter large sets of materialized `change_events` and reveal live items in Windows Explorer |
| **Growth Analytics** | React | Review detected anomalies, top growing folders, largest additions/deletions, category growth breakdown, and trigger CSV/JSON/Inventory exports |
| **Global Search** | FTS5 (`Ctrl+K` / `Cmd+K`) | Instant substring search across current or all historical snapshots, filtered by extension and minimum size |

The UI only works inside the desktop app, because all of its data comes from the native backend. Opened in a regular browser, it shows a message saying that the desktop app is required.

---

## Architecture

```text
diskdrift/
├── crates/
│   ├── diskdrift-platform/   # Native Windows NTFS scanner, FileId128, ScanControl, USN probing & delta reading
│   ├── diskdrift-diff/       # 4-tier identity resolution, MFT reuse guard, optional partial BLAKE3 hashing
│   ├── diskdrift-store/      # SQLite SCD2 temporal store, FTS5 trigram search, hard-link dedup, crash recovery
│   ├── diskdrift-analytics/  # 4-rule anomaly detection, CSV/JSON & streaming inventory exports, ScanScheduler
│   ├── diskdrift-bench/      # Headless CLI scanner, diff inspector, change viewer & USN probe tool
│   └── diskdrift-app/        # Tauri v2 desktop backend, IPC channels, Explorer reveal & installer config
├── ui/                       # React 19 + TypeScript + Vite + Tailwind + ECharts + TanStack Virtual
├── Cargo.toml
└── Cargo.lock
```

```mermaid
flowchart TD
    A["Windows NTFS Filesystem"] --> B["diskdrift-platform"]
    B --> C["diskdrift-diff"]
    C --> D["diskdrift-store"]
    D --> E[("SQLite SCD2 + FTS5")]
    E --> F["diskdrift-analytics"]
    B --> G["diskdrift-bench CLI"]
    D --> G
    D --> H["diskdrift-app (Tauri v2)"]
    F --> H
    H --> I["React 19 UI"]
    I --> J["Treemap & Heatmap"]
    I --> K["Historical Timeline"]
    I --> L["Change Explorer"]
    I --> M["Growth Analytics & Exports"]
    I --> N["Global FTS5 Search"]
```

---

## Getting Started

### Prerequisites

- Windows 10 or Windows 11
- Rust toolchain (stable) & Cargo
- Node.js & npm
- Microsoft Edge WebView2 Runtime (for desktop app)
- Tauri v2 CLI (`cargo install tauri-cli --version "^2"`) for running `cargo tauri dev` / `cargo tauri build`

### Install Frontend Dependencies

```powershell
npm --prefix ui install
```

### Run Desktop App in Development Mode

```powershell
cd crates
cargo tauri dev
```

### Run Tests, Lints & Frontend Build

```powershell
cargo test --workspace
cargo clippy --workspace --all-targets
npm --prefix ui run build
```

---

## Release Builds & Installers

Run the release script from any directory:

```powershell
.\scripts\build-release.ps1
```

It builds both executables and both installers. Use it instead of calling `cargo build --release` directly: it replaces local paths, such as your user profile and Cargo home, with neutral names so they do not end up in the published files.

Outputs under `target\release\`:

- `diskdrift-app.exe` — desktop binary
- `diskdrift-bench.exe` — headless CLI binary
- `bundle\nsis\DiskDrift_0.1.2_x64-setup.exe` — NSIS installer
- `bundle\msi\DiskDrift_0.1.2_x64_en-US.msi` — MSI installer

---

## Headless CLI (`diskdrift-bench`)

The default database path for CLI commands is `diskdrift_bench.db`.

```powershell
# Scan a drive or folder and commit a snapshot
.\target\release\diskdrift-bench.exe scan D:\ --threads 8 --db diskdrift_bench.db

# Enable optional partial BLAKE3 verification for ambiguous move collisions
.\target\release\diskdrift-bench.exe scan D:\ --threads 8 --verify-hash --db diskdrift_bench.db

# Delta-only diff between two snapshot sequence numbers
.\target\release\diskdrift-bench.exe diff --db diskdrift_bench.db --a 1 --b 2 --limit 25

# Inspect materialized change events and category growth for a snapshot
.\target\release\diskdrift-bench.exe changes --db diskdrift_bench.db --snap-id 2 --min-bytes 1048576

# Probe NTFS USN Change Journal availability and read speed (requires Admin)
.\target\release\diskdrift-bench.exe usn-probe C --max-records 50000
```

---

## License

License information will be added here.

---

<p align="center">
  <strong>DiskDrift</strong><br>
  Track Windows disk space changes over time.
</p>

## License

DiskDrift is source-available software distributed
under a proprietary non-commercial license.

Personal and non-commercial use is permitted under
the terms in the [LICENSE](LICENSE.md) file.

Commercial use requires a separate written license
from the copyright holder.

For commercial licensing inquiries, please contact
the project owner.
