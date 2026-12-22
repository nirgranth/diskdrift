import React, { useEffect, useState } from "react";
import {
  AnomalyAlert,
  api,
  CategoryGrowthRow,
  DiffRow,
  HeatmapNode,
} from "../lib/tauriApi";
import { formatBytes } from "../lib/squarify";

interface Props {
  volumeId: number;
  snapId: number;
  seqA?: number;
  snapSeq: number;
  heatmapNodes: HeatmapNode[];
  changes: DiffRow[];
  categories: CategoryGrowthRow[];
  anomalies: AnomalyAlert[];
}

export const GrowthDashboard: React.FC<Props> = ({
  volumeId,
  snapId,
  seqA,
  snapSeq,
  heatmapNodes,
  changes,
  categories,
  anomalies,
}) => {
  const [exportMsg, setExportMsg] = useState<string | null>(null);
  const [isExporting, setIsExporting] = useState<boolean>(false);

  useEffect(() => {
    setExportMsg(null);
  }, [volumeId, snapId]);

  const growingDirs = [...heatmapNodes]
    .filter((n) => n.isDir && n.deltaAlloc > 0)
    .sort((a, b) => b.deltaAlloc - a.deltaAlloc)
    .slice(0, 6);

  const largestAdded = [...changes]
    .filter(
      (c) =>
        !c.isDir &&
        c.deltaAlloc > 0 &&
        (c.changeType === "ADDED" || c.changeType === "SIZE_INCREASED")
    )
    .sort((a, b) => b.deltaAlloc - a.deltaAlloc)
    .slice(0, 6);

  const largestDeleted = [...changes]
    .filter(
      (c) =>
        !c.isDir &&
        c.deltaAlloc < 0 &&
        (c.changeType === "DELETED" || c.changeType === "SIZE_DECREASED")
    )
    .sort((a, b) => a.deltaAlloc - b.deltaAlloc)
    .slice(0, 6);

  const handleExport = async (kind: "csv" | "json" | "inventory") => {
    if (isExporting) return;
    setIsExporting(true);
    try {
      const ts = new Date().toISOString().slice(0, 10);
      if (kind === "csv") {
        const res = await api.exportChangeCsv(
          snapId,
          `diskdrift_changes_vol${volumeId}_snap${snapSeq}_${ts}.csv`
        );
        setExportMsg(`Exported ${res.count.toLocaleString()} change events to ${res.path}`);
      } else if (kind === "json") {
        const res = await api.exportChangeJson(
          volumeId,
          snapId,
          `diskdrift_report_vol${volumeId}_snap${snapSeq}_${ts}.json`
        );
        setExportMsg(`Exported JSON report (${res.count.toLocaleString()} events + anomalies) to ${res.path}`);
      } else {
        const res = await api.exportInventoryCsv(
          volumeId,
          snapSeq,
          `diskdrift_inventory_vol${volumeId}_snap${snapSeq}_${ts}.csv`,
          snapId
        );
        setExportMsg(`Exported ${res.count.toLocaleString()} inventory rows to ${res.path}`);
      }
    } catch (err: any) {
      setExportMsg(`Export failed: ${String(err)}`);
    } finally {
      setIsExporting(false);
    }
  };

  return (
    <div className="flex h-full flex-col gap-4 overflow-auto">
      {/* Top Action Bar: Anomaly Summary + Export Controls */}
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-slate-800 bg-slate-900 p-3 text-xs">
        <div className="flex min-w-0 flex-wrap items-center gap-2">
          <span className="font-semibold text-slate-200">
            {seqA !== undefined && seqA !== snapSeq
              ? `Snapshot #${seqA} → #${snapSeq} Intelligence`
              : `Snapshot #${snapSeq} Intelligence`}
          </span>
          {seqA !== undefined && seqA !== snapSeq && (
            <span className="rounded bg-slate-800 px-1.5 py-0.5 text-[10px] text-slate-400">
              Anomalies &amp; Changes/JSON exports use #{snapSeq} vs previous snapshot
            </span>
          )}
          {exportMsg && (
            <span title={exportMsg} className="truncate font-mono text-[11px] text-sky-300">
              {exportMsg}
            </span>
          )}
        </div>
        <div className="flex items-center gap-2">
          {(() => {
            const exportsDisabled = isExporting || !volumeId || !snapId || volumeId <= 0 || snapId <= 0;
            const btnCls =
              "rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-slate-200 hover:bg-slate-800 disabled:cursor-not-allowed disabled:opacity-40";
            return (
              <>
                <button
                  disabled={exportsDisabled}
                  onClick={() => handleExport("csv")}
                  title={`Exports materialized change events for Snapshot #${snapSeq} vs its previous snapshot`}
                  className={btnCls}
                >
                  Export #{snapSeq} Changes CSV
                </button>
                <button
                  disabled={exportsDisabled}
                  onClick={() => handleExport("json")}
                  title={`Exports JSON report (anomalies + changes) for Snapshot #${snapSeq} vs its previous snapshot`}
                  className={btnCls}
                >
                  Export #{snapSeq} Report JSON
                </button>
                <button
                  disabled={exportsDisabled}
                  onClick={() => handleExport("inventory")}
                  title={`Exports full point-in-time inventory at Snapshot #${snapSeq}`}
                  className={btnCls}
                >
                  Export #{snapSeq} Inventory CSV
                </button>
              </>
            );
          })()}
        </div>
      </div>

      {/* Anomaly Alerts Banner */}
      {anomalies.length > 0 && (
        <div className="rounded-lg border border-amber-500/40 bg-amber-950/20 p-3">
          <div className="mb-2 text-xs font-semibold uppercase tracking-wide text-amber-300">
            Detected Storage Anomalies — Snapshot #{snapSeq} vs previous snapshot ({anomalies.length})
          </div>
          <div className="space-y-1.5 text-xs">
            {anomalies.map((a, idx) => (
              <div
                key={`${a.kind}-${idx}`}
                className="flex items-center justify-between gap-3 rounded bg-slate-950/70 px-3 py-2"
              >
                <div className="flex items-center gap-2">
                  <span
                    className={`rounded px-1.5 py-0.5 text-[10px] font-bold ${
                      a.severity === "CRITICAL"
                        ? "bg-rose-500/20 text-rose-300"
                        : "bg-amber-500/20 text-amber-300"
                    }`}
                  >
                    {a.severity}
                  </span>
                  <span className="text-slate-100">{a.message}</span>
                </div>
                <span className="shrink-0 font-mono text-rose-300">
                  {formatBytes(a.deltaAllocBytes, true)}
                  {a.zScore !== null ? ` (${a.zScore}σ)` : ""}
                </span>
              </div>
            ))}
          </div>
        </div>
      )}

      {/* 4-Card Growth Breakdown */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        <div className="rounded-lg border border-slate-800 bg-slate-900 p-4">
          <h3 className="mb-3 text-sm font-semibold text-slate-200">
            Top Growing Directories <span className="text-xs font-normal text-slate-500">(Current Folder)</span>
          </h3>
          <div className="space-y-2 text-xs">
            {growingDirs.map((d) => (
              <div key={d.entityId} className="flex items-center justify-between rounded bg-slate-950/60 px-3 py-2">
                <span className="font-medium text-slate-100">{d.name}</span>
                <span className="font-mono font-semibold text-rose-400">
                  {formatBytes(d.deltaAlloc, true)}
                  {d.pctChange !== null ? ` (+${d.pctChange}%)` : ""}
                </span>
              </div>
            ))}
          </div>
        </div>

        <div className="rounded-lg border border-slate-800 bg-slate-900 p-4">
          <h3 className="mb-3 text-sm font-semibold text-slate-200">Storage Growth by File Category</h3>
          <div className="space-y-2 text-xs">
            {categories.map((c) => (
              <div key={c.category} className="flex items-center justify-between rounded bg-slate-950/60 px-3 py-2">
                <span className="capitalize text-slate-200">
                  {c.category} <span className="text-slate-500">({c.eventCount.toLocaleString()} events)</span>
                </span>
                <span className={`font-mono font-semibold ${c.netDeltaAlloc >= 0 ? "text-rose-400" : "text-emerald-400"}`}>
                  {formatBytes(c.netDeltaAlloc, true)}
                </span>
              </div>
            ))}
          </div>
        </div>

        <div className="rounded-lg border border-slate-800 bg-slate-900 p-4">
          <h3 className="mb-3 text-sm font-semibold text-slate-200">
            Largest Newly Added / Grown Files <span className="text-xs font-normal text-slate-500">(Top 500 Changes)</span>
          </h3>
          <div className="space-y-2 text-xs">
            {largestAdded.map((f, idx) => (
              <div
                key={`${f.entityId}-${f.changeType}-${f.newName ?? f.oldName ?? ""}-${idx}`}
                className="flex items-center justify-between rounded bg-slate-950/60 px-3 py-2"
              >
                <span className="truncate pr-2 text-slate-100">{f.newName ?? f.oldName}</span>
                <span className="font-mono font-semibold text-sky-400">{formatBytes(f.deltaAlloc, true)}</span>
              </div>
            ))}
          </div>
        </div>

        <div className="rounded-lg border border-slate-800 bg-slate-900 p-4">
          <h3 className="mb-3 text-sm font-semibold text-slate-200">
            Largest Deleted / Shrunk Files <span className="text-xs font-normal text-slate-500">(Top 500 Changes)</span>
          </h3>
          <div className="space-y-2 text-xs">
            {largestDeleted.map((f, idx) => (
              <div
                key={`${f.entityId}-${f.changeType}-${f.oldName ?? f.newName ?? ""}-${idx}`}
                className="flex items-center justify-between rounded bg-slate-950/60 px-3 py-2"
              >
                <span className="truncate pr-2 text-slate-100">{f.oldName ?? f.newName}</span>
                <span className="font-mono font-semibold text-emerald-400">{formatBytes(f.deltaAlloc, true)}</span>
              </div>
            ))}
          </div>
        </div>
      </div>
    </div>
  );
};
