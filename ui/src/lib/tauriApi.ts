import { invoke, Channel } from "@tauri-apps/api/core";

export interface VolumeSummary {
  volumeId: number;
  mountPoint: string;
  fsType: string;
  totalBytes: number;
  snapshotCount: number;
}

export interface SystemDriveInfo {
  mountPoint: string;
  label: string;
  fsType: string;
  driveKind: string;
  totalBytes: number;
  freeBytes: number;
  usedBytes: number;
}

export interface DeleteSnapshotSummary {
  deletedSnapId: number;
  deletedSnapSeq: number;
  volumeId: number;
  versionsRemoved: number;
  entitiesPruned: number;
  remainingSnapshots: number;
}

export interface DbInfo {
  dbPath: string;
  sizeBytes: number;
}

export interface SnapshotTimelinePoint {
  snapId: number;
  snapSeq: number;
  scanMode: string;
  status: string;
  completedAt: number;
  totalFiles: number;
  totalDirs: number;
  totalLogicalBytes: number;
  totalAllocBytes: number;
  accessDeniedCount: number;
  addedBytes: number;
  removedBytes: number;
}

export interface HeatmapNode {
  entityId: number;
  name: string;
  isDir: boolean;
  oldAlloc: number;
  newAlloc: number;
  oldLogical: number;
  newLogical: number;
  deltaAlloc: number;
  deltaLogical: number;
  displayAreaBytes: number;
  heatmapState: "ADDED" | "DELETED" | "GREW" | "SHRANK" | "UNCHANGED";
  pctChange: number | null;
  fileCount: number;
  isPartial: boolean;
}

export interface DiffRow {
  entityId: number;
  isDir: boolean;
  changeType: string;
  oldName: string | null;
  newName: string | null;
  oldAllocSize: number;
  newAllocSize: number;
  deltaAlloc: number;
  confidence: string;
}

export interface DiffPage {
  rows: DiffRow[];
  totalCount: number;
}

export interface SearchHit {
  entityId: number;
  name: string;
  isDir: boolean;
  logicalSize: number;
  allocSize: number;
  validFromSeq: number;
  validToSeq: number | null;
  category: string;
}

export interface AnomalyAlert {
  kind: string;
  severity: "WARNING" | "CRITICAL";
  entityId: number | null;
  name: string;
  deltaAllocBytes: number;
  zScore: number | null;
  message: string;
}

export interface ExportResult {
  count: number;
  path: string;
}

export interface CategoryGrowthRow {
  category: string;
  eventCount: number;
  netDeltaAlloc: number;
  addedAlloc: number;
  removedAlloc: number;
}

export type ScanProgressEvent =
  | { event: "started"; data: { root: string } }
  | {
      event: "progress";
      data: {
        filesScanned: number;
        dirsScanned: number;
        accessDenied: number;
        totalAllocBytes: number;
        currentDir: string;
        elapsedMs: number;
        itemsPerSec: number;
        paused: boolean;
      };
    }
  | {
      event: "committing";
      data: {
        filesScanned: number;
        dirsScanned: number;
      };
    }
  | {
      event: "completed";
      data: {
        volumeId: number;
        rootEntityId: number | null;
        snapId: number;
        snapSeq: number;
        files: number;
        dirs: number;
        elapsedMs: number;
        changeEvents: number;
      };
    }
  | { event: "cancelled" }
  | { event: "error"; data: { message: string } };

export const api = {
  async listSystemDrives(): Promise<SystemDriveInfo[]> {
    return invoke("list_system_drives");
  },
  async getVolumeRoot(volumeId: number, seq: number): Promise<[number, string] | null> {
    return invoke("get_volume_root", { volumeId, seq });
  },
  async listVolumes(): Promise<VolumeSummary[]> {
    return invoke("list_volumes");
  },
  async listSnapshotTimeline(volumeId: number): Promise<SnapshotTimelinePoint[]> {
    return invoke("list_snapshot_timeline", { volumeId });
  },
  async getHeatmap(volumeId: number, rootEntityId: number, seqA: number, seqB: number): Promise<HeatmapNode[]> {
    return invoke("get_heatmap", { volumeId, rootEntityId, seqA, seqB });
  },
  async diffSnapshots(volumeId: number, seqA: number, seqB: number, limit = 500): Promise<DiffRow[]> {
    return invoke("diff_snapshots", { volumeId, seqA, seqB, limit });
  },
  async queryDiffEvents(
    volumeId: number,
    seqA: number,
    seqB: number,
    search: string | null,
    changeType: string | null,
    sortBy: "absDelta" | "largestAdd" | "largestDel",
    limit = 500,
    offset = 0
  ): Promise<DiffPage> {
    return invoke("query_diff_events", {
      volumeId,
      seqA,
      seqB,
      search,
      changeType,
      sortBy,
      limit,
      offset,
    });
  },
  async reconstructPath(entityId: number, seq: number): Promise<[number, string][]> {
    return invoke("reconstruct_path", { entityId, seq });
  },
  async getCategoryGrowth(snapId: number): Promise<CategoryGrowthRow[]> {
    return invoke("get_category_growth", { snapId });
  },
  async getCategoryGrowthRange(volumeId: number, seqA: number, seqB: number): Promise<CategoryGrowthRow[]> {
    return invoke("get_category_growth_range", { volumeId, seqA, seqB });
  },
  async startScan(
    root: string,
    threads: number,
    onProgress: (ev: ScanProgressEvent) => void,
    forceFull = true
  ): Promise<void> {
    const ch = new Channel<ScanProgressEvent>();
    ch.onmessage = onProgress;
    await invoke("start_scan", { root, threads, forceFull, onEvent: ch });
  },
  async pauseScan(): Promise<void> {
    await invoke("pause_scan");
  },
  async resumeScan(): Promise<void> {
    await invoke("resume_scan");
  },
  async cancelScan(): Promise<void> {
    await invoke("cancel_scan");
  },
  async searchInventory(
    volumeId: number,
    query: string,
    seq: number | null,
    extFilter: string | null,
    minBytes: number,
    limit = 60
  ): Promise<SearchHit[]> {
    return invoke("search_inventory", { volumeId, query, seq, extFilter, minBytes, limit });
  },
  async getAnomalies(volumeId: number, snapId: number): Promise<AnomalyAlert[]> {
    return invoke("get_anomalies", { volumeId, snapId });
  },
  async exportChangeCsv(snapId: number, outPath: string): Promise<ExportResult> {
    return invoke("export_change_csv", { snapId, outPath });
  },
  async exportChangeJson(volumeId: number, snapId: number, outPath: string): Promise<ExportResult> {
    return invoke("export_change_json", { volumeId, snapId, outPath });
  },
  async exportInventoryCsv(
    volumeId: number,
    snapSeq: number,
    outPath: string,
    snapId?: number
  ): Promise<ExportResult> {
    return invoke("export_inventory_csv", { volumeId, snapId: snapId ?? null, snapSeq, outPath });
  },
  async revealEntityInExplorer(entityId: number, seq: number): Promise<boolean> {
    return invoke("reveal_entity_in_explorer", { entityId, seq });
  },
  async revealInExplorer(path: string): Promise<void> {
    await invoke("reveal_in_explorer", { path });
  },
  async deleteSnapshot(snapId: number): Promise<DeleteSnapshotSummary> {
    return invoke("delete_snapshot", { snapId });
  },
  async getDbInfo(): Promise<DbInfo> {
    return invoke("get_db_info");
  },
};
