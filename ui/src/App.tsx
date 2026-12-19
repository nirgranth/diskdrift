import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  api,
  AnomalyAlert,
  CategoryGrowthRow,
  DbInfo,
  DiffRow,
  HeatmapNode,
  SnapshotTimelinePoint,
  SystemDriveInfo,
  VolumeSummary,
} from "./lib/tauriApi";
import { formatBytes } from "./lib/squarify";
import { TreemapCanvas } from "./components/TreemapCanvas";
import { HistoricalTimeline } from "./components/HistoricalTimeline";
import { ChangeExplorer } from "./components/ChangeExplorer";
import { GrowthDashboard } from "./components/GrowthDashboard";
import { GlobalSearch } from "./components/GlobalSearch";

type Tab = "treemap" | "timeline" | "changes" | "analytics";

interface LiveScanProgress {
  root: string;
  phase: "scanning" | "committing";
  filesScanned: number;
  dirsScanned: number;
  accessDenied: number;
  totalAllocBytes: number;
  currentDir: string;
  elapsedMs: number;
  itemsPerSec: number;
  paused: boolean;
}

const CUSTOM_TARGET_VALUE = "__CUSTOM__";

export const App: React.FC = () => {
  const [tab, setTab] = useState<Tab>("treemap");
  const [systemDrives, setSystemDrives] = useState<SystemDriveInfo[]>([]);
  const [volumes, setVolumes] = useState<VolumeSummary[]>([]);
  const [drivesLoaded, setDrivesLoaded] = useState<boolean>(false);
  const [scanTarget, setScanTarget] = useState<string>("");
  const [customPath, setCustomPath] = useState<string>("");
  const [useCustomPath, setUseCustomPath] = useState<boolean>(false);
  const [activeVol, setActiveVol] = useState<number | null>(null);
  const [timeline, setTimeline] = useState<SnapshotTimelinePoint[]>([]);
  const [seqA, setSeqA] = useState<number>(1);
  const [seqB, setSeqB] = useState<number>(1);

  const [breadcrumbs, setBreadcrumbs] = useState<Array<{ id: number; name: string }>>([]);
  const [heatmapNodes, setHeatmapNodes] = useState<HeatmapNode[]>([]);
  const [changes, setChanges] = useState<DiffRow[]>([]);
  const [categories, setCategories] = useState<CategoryGrowthRow[]>([]);
  const [anomalies, setAnomalies] = useState<AnomalyAlert[]>([]);

  const [vizMode, setVizMode] = useState<"treemap" | "heatmap">("treemap");
  const [sizeBasis, setSizeBasis] = useState<"alloc" | "logical">("alloc");
  const [deltaBasis, setDeltaBasis] = useState<"bytes" | "percent">("bytes");
  const [isScanning, setIsScanning] = useState<boolean>(false);
  const [deletingSnapId, setDeletingSnapId] = useState<number | null>(null);
  const [dbInfo, setDbInfo] = useState<DbInfo | null>(null);
  const [liveProgress, setLiveProgress] = useState<LiveScanProgress | null>(null);
  const [scanStatus, setScanStatus] = useState<string | null>(null);
  const activeVolRef = useRef<number | null>(null);
  const refreshReqRef = useRef(0);
  const volumeReqRef = useRef(0);
  const comparisonReqRef = useRef(0);

  useEffect(() => {
    activeVolRef.current = activeVol;
  }, [activeVol]);

  const clearVolumeScopedState = useCallback(() => {
    setTimeline([]);
    setBreadcrumbs([]);
    setHeatmapNodes([]);
    setChanges([]);
    setCategories([]);
    setAnomalies([]);
  }, []);

  const loadVolumeData = useCallback(async (volId: number) => {
    const reqId = ++volumeReqRef.current;
    comparisonReqRef.current++;
    const pts = await api.listSnapshotTimeline(volId);
    if (reqId !== volumeReqRef.current) return;
    setTimeline(pts);
    if (pts.length === 0) {
      clearVolumeScopedState();
      return;
    }
    const nextSeqA = pts.length >= 2 ? pts[pts.length - 2].snapSeq : pts[0].snapSeq;
    const nextSeqB = pts[pts.length - 1].snapSeq;
    setSeqA(nextSeqA);
    setSeqB(nextSeqB);
    setVizMode(pts.length >= 2 ? "heatmap" : "treemap");
    const rootInfo = await api.getVolumeRoot(volId, nextSeqB);
    if (reqId !== volumeReqRef.current) return;
    if (rootInfo) {
      setBreadcrumbs([{ id: rootInfo[0], name: rootInfo[1] }]);
    } else {
      setBreadcrumbs([]);
    }
  }, [clearVolumeScopedState]);

  const refreshAll = useCallback(
    async (preferredRoot?: string, preferredVolId?: number) => {
      const refreshId = ++refreshReqRef.current;
      const [drives, vols, db] = await Promise.all([
        api.listSystemDrives(),
        api.listVolumes(),
        api.getDbInfo(),
      ]);
      if (refreshId !== refreshReqRef.current) return;
      setSystemDrives(drives);
      setVolumes(vols);
      setDbInfo(db);
      setDrivesLoaded(true);

      let chosenVol: VolumeSummary | undefined;
      if (preferredVolId !== undefined) {
        chosenVol = vols.find((v) => v.volumeId === preferredVolId);
      }
      if (!chosenVol && preferredRoot) {
        chosenVol = vols.find(
          (v) => v.mountPoint.toLowerCase() === preferredRoot.toLowerCase()
        );
      }
      if (!chosenVol && vols.length > 0 && !preferredRoot) {
        chosenVol = vols[0];
      }

      if (chosenVol) {
        if (activeVolRef.current !== chosenVol.volumeId) {
          clearVolumeScopedState();
        }
        activeVolRef.current = chosenVol.volumeId;
        setActiveVol(chosenVol.volumeId);
        setScanTarget(chosenVol.mountPoint);
        await loadVolumeData(chosenVol.volumeId);
      } else {
        volumeReqRef.current++;
        comparisonReqRef.current++;
        activeVolRef.current = null;
        setActiveVol(null);
        if (!preferredRoot && drives.length > 0) {
          setScanTarget(drives[0].mountPoint);
        }
        clearVolumeScopedState();
      }
    },
    [clearVolumeScopedState, loadVolumeData]
  );

  useEffect(() => {
    refreshAll().catch((err) => {
      setScanStatus(`Could not load drives: ${String(err)}`);
      setDrivesLoaded(true);
    });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const currentRootId = breadcrumbs[breadcrumbs.length - 1]?.id ?? null;

  useEffect(() => {
    if (activeVol === null || currentRootId === null || timeline.length === 0) {
      return;
    }
    let cancelled = false;
    api.getHeatmap(activeVol, currentRootId, seqA, seqB).then((nodes) => {
      if (!cancelled) setHeatmapNodes(nodes);
    });
    api.diffSnapshots(activeVol, seqA, seqB, 500).then((rows) => {
      if (!cancelled) setChanges(rows);
    });
    if (seqA !== seqB) {
      api.getCategoryGrowthRange(activeVol, seqA, seqB).then((rows) => {
        if (!cancelled) setCategories(rows);
      });
    } else {
      const snapB = timeline.find((t) => t.snapSeq === seqB);
      if (snapB) {
        api.getCategoryGrowth(snapB.snapId).then((rows) => {
          if (!cancelled) setCategories(rows);
        });
      }
    }
    const snapB = timeline.find((t) => t.snapSeq === seqB);
    if (snapB) {
      api.getAnomalies(activeVol, snapB.snapId).then((rows) => {
        if (!cancelled) setAnomalies(rows);
      });
    }
    return () => {
      cancelled = true;
    };
  }, [activeVol, currentRootId, seqA, seqB, timeline]);

  const handleSelectComparison = useCallback(
    async (nextA: number, nextB: number) => {
      const a = Math.min(nextA, nextB);
      const b = Math.max(nextA, nextB);
      const reqId = ++comparisonReqRef.current;
      const volAtStart = activeVol;
      setSeqA(a);
      setSeqB(b);
      if (volAtStart !== null) {
        const rootInfo = await api.getVolumeRoot(volAtStart, b);
        if (reqId !== comparisonReqRef.current) return;
        if (rootInfo) {
          setBreadcrumbs((prev) =>
            prev.length <= 1 ? [{ id: rootInfo[0], name: rootInfo[1] }] : prev
          );
        }
      }
    },
    [activeVol]
  );

  const driveOptions = useMemo(() => {
    const map = new Map<string, { mountPoint: string; label: string; vol?: VolumeSummary }>();
    for (const d of systemDrives) {
      const key = d.mountPoint.toLowerCase();
      map.set(key, {
        mountPoint: d.mountPoint,
        label: `${d.mountPoint} (${d.fsType} · ${formatBytes(d.totalBytes)})`,
      });
    }
    for (const v of volumes) {
      const key = v.mountPoint.toLowerCase();
      const existing = map.get(key);
      if (existing) {
        existing.vol = v;
        existing.label = `${existing.mountPoint} (${v.fsType} · ${v.snapshotCount} snap${v.snapshotCount === 1 ? "" : "s"})`;
      } else {
        map.set(key, {
          mountPoint: v.mountPoint,
          label: `${v.mountPoint} (${v.fsType} · ${v.snapshotCount} snap${v.snapshotCount === 1 ? "" : "s"})`,
          vol: v,
        });
      }
    }
    return Array.from(map.values());
  }, [systemDrives, volumes]);

  // With nothing to pick from (drives are only listed on Windows), a path must be typed.
  const customPathActive = useCustomPath || (drivesLoaded && driveOptions.length === 0);
  const effectiveTarget = customPathActive ? customPath.trim() : scanTarget;

  const handleTargetSelect = async (value: string) => {
    if (value === CUSTOM_TARGET_VALUE) {
      setUseCustomPath(true);
      return;
    }
    setUseCustomPath(false);
    setScanTarget(value);
    const matchedVol = volumes.find(
      (v) => v.mountPoint.toLowerCase() === value.toLowerCase()
    );
    if (matchedVol) {
      clearVolumeScopedState();
      activeVolRef.current = matchedVol.volumeId;
      setActiveVol(matchedVol.volumeId);
      await loadVolumeData(matchedVol.volumeId);
    } else {
      volumeReqRef.current++;
      comparisonReqRef.current++;
      activeVolRef.current = null;
      setActiveVol(null);
      clearVolumeScopedState();
    }
  };

  const handleDeleteSnapshot = async (snapId: number, snapSeq: number) => {
    if (isScanning || deletingSnapId !== null) return;
    setDeletingSnapId(snapId);
    setScanStatus(`Deleting Snap #${snapSeq} & compacting database...`);
    try {
      const res = await api.deleteSnapshot(snapId);
      setScanStatus(
        `Deleted Snap #${res.deletedSnapSeq} (${res.versionsRemoved.toLocaleString()} versions removed).`
      );
      await refreshAll(
        res.remainingSnapshots > 0 ? scanTarget : undefined,
        res.remainingSnapshots > 0 ? res.volumeId : undefined
      );
    } catch (err: any) {
      setScanStatus(`Delete failed: ${String(err)}`);
    } finally {
      setDeletingSnapId(null);
    }
  };

  const handleScan = async () => {
    if (!effectiveTarget || isScanning || deletingSnapId !== null) return;
    setIsScanning(true);
    setScanStatus(`Starting scan of ${effectiveTarget}...`);
    setLiveProgress({
      root: effectiveTarget,
      phase: "scanning",
      filesScanned: 0,
      dirsScanned: 0,
      accessDenied: 0,
      totalAllocBytes: 0,
      currentDir: effectiveTarget,
      elapsedMs: 0,
      itemsPerSec: 0,
      paused: false,
    });
    try {
      await api.startScan(effectiveTarget, 8, (ev) => {
        if (ev.event === "started") {
          setScanStatus(`Scanning ${ev.data.root}...`);
        } else if (ev.event === "progress") {
          setLiveProgress({
            root: effectiveTarget,
            phase: "scanning",
            filesScanned: ev.data.filesScanned,
            dirsScanned: ev.data.dirsScanned,
            accessDenied: ev.data.accessDenied,
            totalAllocBytes: ev.data.totalAllocBytes,
            currentDir: ev.data.currentDir,
            elapsedMs: ev.data.elapsedMs,
            itemsPerSec: ev.data.itemsPerSec,
            paused: ev.data.paused,
          });
        } else if (ev.event === "committing") {
          setLiveProgress((prev) =>
            prev
              ? {
                  ...prev,
                  phase: "committing",
                  filesScanned: ev.data.filesScanned,
                  dirsScanned: ev.data.dirsScanned,
                }
              : null
          );
          setScanStatus(
            `Saving ${ev.data.filesScanned.toLocaleString()} files & building diffs...`
          );
        } else if (ev.event === "completed") {
          setScanStatus(
            `Snap #${ev.data.snapSeq} committed (${ev.data.files.toLocaleString()} files in ${(
              ev.data.elapsedMs / 1000
            ).toFixed(1)}s)`
          );
          setLiveProgress(null);
          refreshAll(effectiveTarget, ev.data.volumeId).finally(() => {
            setIsScanning(false);
          });
        } else if (ev.event === "cancelled") {
          setScanStatus("Scan cancelled safely.");
          setLiveProgress(null);
          setIsScanning(false);
        } else if (ev.event === "error") {
          setScanStatus(`Error: ${ev.data.message}`);
          setLiveProgress(null);
          setIsScanning(false);
        }
      });
    } catch (err: any) {
      setScanStatus(`Scan failed: ${String(err)}`);
      setLiveProgress(null);
      setIsScanning(false);
    }
  };

  return (
    <div className="flex h-screen flex-col bg-slate-950 text-slate-100">
      <header className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800 bg-slate-900/90 px-4 py-2.5">
        <div className="flex flex-wrap items-center gap-2.5">
          <div className="text-base font-bold tracking-tight text-sky-400">DiskDrift</div>
          <select
            value={customPathActive ? CUSTOM_TARGET_VALUE : scanTarget}
            disabled={isScanning || deletingSnapId !== null}
            onChange={(e) => handleTargetSelect(e.target.value)}
            className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-xs text-slate-100 disabled:opacity-50"
          >
            {!drivesLoaded && <option value="">Loading drives...</option>}
            {driveOptions.map((opt) => (
              <option key={opt.mountPoint} value={opt.mountPoint}>
                {opt.label}
              </option>
            ))}
            <option value={CUSTOM_TARGET_VALUE}>Custom folder path...</option>
          </select>
          {customPathActive && (
            <input
              type="text"
              value={customPath}
              disabled={isScanning || deletingSnapId !== null}
              onChange={(e) => setCustomPath(e.target.value)}
              placeholder="e.g. C:\dev or D:\Projects"
              className="w-48 rounded border border-slate-700 bg-slate-950 px-2.5 py-1 font-mono text-xs text-slate-100"
            />
          )}
          {activeVol !== null && timeline.length > 0 && (
            <div className="flex items-center gap-1.5 rounded border border-slate-700 bg-slate-950 px-2 py-1 text-xs">
              <span className="text-slate-400">Compare</span>
              <select
                aria-label="Baseline snapshot"
                value={seqA}
                onChange={(e) => handleSelectComparison(Number(e.target.value), seqB)}
                className="bg-slate-950 font-mono text-slate-200 focus:outline-none"
              >
                {timeline.map((p) => (
                  <option key={p.snapSeq} value={p.snapSeq}>
                    #{p.snapSeq} ({new Date(p.completedAt * 1000).toLocaleDateString()})
                  </option>
                ))}
              </select>
              <span className="text-slate-500">→</span>
              <select
                aria-label="Target snapshot"
                value={seqB}
                onChange={(e) => handleSelectComparison(seqA, Number(e.target.value))}
                className="bg-slate-950 font-mono text-sky-300 focus:outline-none"
              >
                {timeline.map((p) => (
                  <option key={p.snapSeq} value={p.snapSeq}>
                    #{p.snapSeq} ({new Date(p.completedAt * 1000).toLocaleDateString()})
                  </option>
                ))}
              </select>
            </div>
          )}
        </div>

        {activeVol !== null && <GlobalSearch volumeId={activeVol} currentSeq={seqB} />}

        <div className="flex items-center gap-2">
          {scanStatus && !liveProgress && (
            <span className="max-w-md truncate text-xs text-sky-300">{scanStatus}</span>
          )}
          <button
            onClick={handleScan}
            disabled={isScanning || deletingSnapId !== null || !effectiveTarget}
            className="rounded bg-sky-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-sky-500 disabled:cursor-not-allowed disabled:opacity-50"
          >
            {isScanning ? "Scanning..." : "Scan Drive"}
          </button>
          {isScanning && (
            <>
              <button
                onClick={() =>
                  liveProgress?.paused ? api.resumeScan() : api.pauseScan()
                }
                className="rounded border border-slate-700 px-2.5 py-1.5 text-xs text-slate-200 hover:bg-slate-800"
              >
                {liveProgress?.paused ? "Resume" : "Pause"}
              </button>
              <button
                onClick={() => api.cancelScan()}
                className="rounded border border-rose-700/70 px-2.5 py-1.5 text-xs text-rose-300 hover:bg-rose-950/50"
              >
                Cancel
              </button>
            </>
          )}
        </div>
      </header>

      {liveProgress && (
        <div className="flex flex-wrap items-center justify-between gap-3 border-b border-sky-900/60 bg-sky-950/30 px-4 py-2 text-xs">
          <div className="flex items-center gap-3">
            <span className="inline-block h-2 w-2 animate-pulse rounded-full bg-sky-400" />
            <span className="font-semibold text-sky-300">
              {liveProgress.phase === "committing"
                ? "Committing snapshot to SQLite..."
                : liveProgress.paused
                ? "Paused"
                : `Scanning ${liveProgress.root}`}
            </span>
            <span className="font-mono text-slate-200">
              {liveProgress.filesScanned.toLocaleString()} files ·{" "}
              {liveProgress.dirsScanned.toLocaleString()} dirs ·{" "}
              {formatBytes(liveProgress.totalAllocBytes)}
            </span>
            {liveProgress.itemsPerSec > 0 && (
              <span className="font-mono text-slate-400">
                ({liveProgress.itemsPerSec.toLocaleString()} items/s ·{" "}
                {(liveProgress.elapsedMs / 1000).toFixed(1)}s)
              </span>
            )}
            {liveProgress.accessDenied > 0 && (
              <span className="text-amber-400">
                {liveProgress.accessDenied} access denied
              </span>
            )}
          </div>
          <div className="max-w-lg truncate font-mono text-[11px] text-slate-400">
            {liveProgress.currentDir}
          </div>
        </div>
      )}

      <nav className="flex items-center justify-between border-b border-slate-800 bg-slate-900/50 px-4">
        <div className="flex gap-1">
          {(
            [
              ["treemap", "Treemap & Heatmap"],
              ["timeline", "Historical Timeline"],
              ["changes", "Change Explorer"],
              ["analytics", "Growth Analytics"],
            ] as const
          ).map(([id, label]) => (
            <button
              key={id}
              onClick={() => setTab(id)}
              className={`border-b-2 px-3.5 py-2.5 text-xs font-medium transition ${
                tab === id
                  ? "border-sky-400 text-sky-300"
                  : "border-transparent text-slate-400 hover:text-slate-200"
              }`}
            >
              {label}
            </button>
          ))}
        </div>

        {tab === "treemap" && (
          <div className="flex items-center gap-2 py-1.5 text-xs">
            <div className="flex overflow-hidden rounded border border-slate-700">
              <button
                onClick={() => setVizMode("treemap")}
                className={`px-2.5 py-1 ${vizMode === "treemap" ? "bg-sky-600 text-white" : "bg-slate-950 text-slate-400"}`}
              >
                Disk Usage
              </button>
              <button
                onClick={() => setVizMode("heatmap")}
                className={`px-2.5 py-1 ${vizMode === "heatmap" ? "bg-sky-600 text-white" : "bg-slate-950 text-slate-400"}`}
              >
                Change Heatmap
              </button>
            </div>
            <button
              onClick={() => setSizeBasis(sizeBasis === "alloc" ? "logical" : "alloc")}
              className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-slate-300"
            >
              Size: {sizeBasis === "alloc" ? "Allocated" : "Logical"}
            </button>
            {vizMode === "heatmap" && (
              <button
                onClick={() => setDeltaBasis(deltaBasis === "bytes" ? "percent" : "bytes")}
                className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-slate-300"
              >
                Delta: {deltaBasis === "bytes" ? "Absolute" : "% Change"}
              </button>
            )}
          </div>
        )}
        {dbInfo && (
          <div
            title={dbInfo.dbPath}
            className="hidden max-w-xs truncate font-mono text-[11px] text-slate-400 xl:block"
          >
            DB: {dbInfo.dbPath} ({formatBytes(dbInfo.sizeBytes)})
          </div>
        )}
      </nav>

      <main className="flex min-h-0 flex-1 flex-col p-4">
        {tab === "treemap" && (
          <div className="flex min-h-0 flex-1 flex-col gap-2">
            <div className="flex items-center gap-1.5 text-xs text-slate-400">
              {breadcrumbs.map((b, idx) => (
                <React.Fragment key={b.id}>
                  {idx > 0 && <span>/</span>}
                  <button
                    onClick={() => setBreadcrumbs(breadcrumbs.slice(0, idx + 1))}
                    className="rounded px-1.5 py-0.5 font-mono text-slate-200 hover:bg-slate-800"
                  >
                    {b.name}
                  </button>
                </React.Fragment>
              ))}
            </div>
            <div className="min-h-0 flex-1">
              <TreemapCanvas
                nodes={heatmapNodes}
                mode={vizMode}
                sizeBasis={sizeBasis}
                deltaBasis={deltaBasis}
                emptyMessage={
                  activeVol === null
                    ? `${effectiveTarget || "This drive"} has not been scanned yet. Click "Scan Drive" above to build the baseline snapshot.`
                    : undefined
                }
                onDrillDown={(node) =>
                  setBreadcrumbs([...breadcrumbs, { id: node.entityId, name: node.name }])
                }
              />
            </div>
          </div>
        )}

        {tab === "timeline" && (
          <HistoricalTimeline
            points={timeline}
            seqA={seqA}
            seqB={seqB}
            isScanning={isScanning}
            deletingSnapId={deletingSnapId}
            onSelectRange={(a, b) => handleSelectComparison(a, b)}
            onDeleteSnapshot={handleDeleteSnapshot}
          />
        )}

        {tab === "changes" && <ChangeExplorer rows={changes} targetSeq={seqB} />}

        {tab === "analytics" && (
          <GrowthDashboard
            volumeId={activeVol ?? 0}
            snapId={timeline.find((t) => t.snapSeq === seqB)?.snapId ?? 0}
            seqA={seqA}
            snapSeq={seqB}
            heatmapNodes={heatmapNodes}
            changes={changes}
            categories={categories}
            anomalies={anomalies}
          />
        )}
      </main>
    </div>
  );
};
