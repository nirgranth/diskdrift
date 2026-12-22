import React, { useEffect, useRef, useState } from "react";
import * as echarts from "echarts";
import { SnapshotTimelinePoint } from "../lib/tauriApi";
import { formatBytes } from "../lib/squarify";

interface Props {
  points: SnapshotTimelinePoint[];
  seqA: number;
  seqB: number;
  isScanning?: boolean;
  deletingSnapId?: number | null;
  onSelectRange: (seqA: number, seqB: number) => void;
  onDeleteSnapshot: (snapId: number, snapSeq: number) => void;
}

export const HistoricalTimeline: React.FC<Props> = ({
  points,
  seqA,
  seqB,
  isScanning = false,
  deletingSnapId = null,
  onSelectRange,
  onDeleteSnapshot,
}) => {
  const chartRef = useRef<HTMLDivElement>(null);
  const [confirmId, setConfirmId] = useState<number | null>(null);

  useEffect(() => {
    if (!chartRef.current || points.length === 0) return;
    const chart = echarts.init(chartRef.current, "dark");

    const labels = points.map((p) =>
      `Snap #${p.snapSeq}\n${new Date(p.completedAt * 1000).toLocaleDateString()}`
    );

    chart.setOption({
      backgroundColor: "transparent",
      tooltip: {
        trigger: "axis",
        formatter: (params: any[]) => {
          const idx = params[0]?.dataIndex ?? 0;
          const p = points[idx];
          if (!p) return "";
          const prev = idx > 0 ? points[idx - 1] : null;
          const removedLabel = p.removedBytes > 0 ? `-${formatBytes(p.removedBytes)}` : "0 B";
          const lines = [
            `<b>Snapshot #${p.snapSeq}</b> (${p.scanMode})`,
            `Allocated: ${formatBytes(p.totalAllocBytes)}`,
            `Logical: ${formatBytes(p.totalLogicalBytes)}`,
            `Added: ${formatBytes(p.addedBytes, true)} | Removed: ${removedLabel}`,
          ];
          if (prev) {
            const netAlloc = p.totalAllocBytes - prev.totalAllocBytes;
            const netLogical = p.totalLogicalBytes - prev.totalLogicalBytes;
            const absChange = Math.abs(netAlloc);
            const churn = p.addedBytes + p.removedBytes;
            lines.push(
              `Net vs #${prev.snapSeq}: ${formatBytes(netAlloc, true)} (Logical ${formatBytes(netLogical, true)})`,
              `Abs Change: ${formatBytes(absChange)} | Churn: ${formatBytes(churn)}`
            );
          }
          lines.push(`Files: ${p.totalFiles.toLocaleString()} | Dirs: ${p.totalDirs.toLocaleString()}`);
          return lines.join("<br/>");
        },
      },
      legend: { top: 4, textStyle: { color: "#cbd5e1" } },
      grid: { left: 68, right: 24, top: 44, bottom: 48 },
      xAxis: { type: "category", data: labels, axisLabel: { color: "#94a3b8" } },
      yAxis: {
        type: "value",
        axisLabel: { color: "#94a3b8", formatter: (v: number) => formatBytes(v) },
        splitLine: { lineStyle: { color: "#1e293b" } },
      },
      series: [
        {
          name: "Allocated Size",
          type: "line",
          smooth: true,
          data: points.map((p) => p.totalAllocBytes),
          lineStyle: { width: 3, color: "#38bdf8" },
          areaStyle: { color: "rgba(56, 189, 248, 0.14)" },
        },
        {
          name: "Added",
          type: "bar",
          stack: "delta",
          barMaxWidth: 22,
          data: points.map((p) => p.addedBytes),
          itemStyle: { color: "#f87171" },
        },
        {
          name: "Removed",
          type: "bar",
          stack: "delta",
          barMaxWidth: 22,
          data: points.map((p) => -p.removedBytes),
          itemStyle: { color: "#34d399" },
        },
      ],
    });

    const onResize = () => chart.resize();
    window.addEventListener("resize", onResize);
    return () => {
      window.removeEventListener("resize", onResize);
      chart.dispose();
    };
  }, [points]);

  return (
    <div className="flex h-full flex-col gap-4">
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-slate-800 bg-slate-900 p-3 text-sm">
        <span className="font-medium text-slate-200">Compare Arbitrary Snapshots</span>
        <div className="flex items-center gap-3">
          <label className="text-slate-400">
            Baseline (A):
            <select
              className="ml-2 rounded border border-slate-700 bg-slate-950 px-2 py-1 text-slate-100"
              value={seqA}
              onChange={(e) => onSelectRange(Number(e.target.value), Math.max(Number(e.target.value), seqB))}
            >
              {points.map((p) => (
                <option key={p.snapSeq} value={p.snapSeq}>
                  Snap #{p.snapSeq} ({new Date(p.completedAt * 1000).toLocaleDateString()})
                </option>
              ))}
            </select>
          </label>
          <label className="text-slate-400">
            Target (B):
            <select
              className="ml-2 rounded border border-slate-700 bg-slate-950 px-2 py-1 text-slate-100"
              value={seqB}
              onChange={(e) => onSelectRange(Math.min(seqA, Number(e.target.value)), Number(e.target.value))}
            >
              {points.map((p) => (
                <option key={p.snapSeq} value={p.snapSeq}>
                  Snap #{p.snapSeq} ({new Date(p.completedAt * 1000).toLocaleDateString()})
                </option>
              ))}
            </select>
          </label>
          {(() => {
            const snapA = points.find((p) => p.snapSeq === seqA);
            const snapB = points.find((p) => p.snapSeq === seqB);
            if (!snapA || !snapB || seqA === seqB) return null;
            const net = snapB.totalAllocBytes - snapA.totalAllocBytes;
            return (
              <span className="rounded border border-slate-700 bg-slate-950 px-2 py-1 font-mono text-xs text-slate-300">
                Net:{" "}
                <span className={net >= 0 ? "text-rose-400" : "text-emerald-400"}>
                  {formatBytes(net, true)}
                </span>{" "}
                · Abs: {formatBytes(Math.abs(net))}
              </span>
            );
          })()}
        </div>
      </div>
      <div ref={chartRef} className="min-h-[300px] flex-1 rounded-lg border border-slate-800 bg-slate-900 p-2" />

      <div className="overflow-hidden rounded-lg border border-slate-800 bg-slate-900">
        <div className="border-b border-slate-800 bg-slate-950/60 px-3 py-2 text-xs font-semibold uppercase tracking-wide text-slate-400">
          Saved Snapshots ({points.length})
        </div>
        {points.length === 0 ? (
          <div className="p-4 text-center text-xs text-slate-400">
            No snapshots saved for the selected drive yet.
          </div>
        ) : (
          <div className="max-h-60 overflow-auto divide-y divide-slate-800/70">
            {[...points].reverse().map((p, revIdx) => {
              const origIdx = points.length - 1 - revIdx;
              const prev = origIdx > 0 ? points[origIdx - 1] : null;
              const netDelta = prev ? p.totalAllocBytes - prev.totalAllocBytes : null;
              const isConfirming = confirmId === p.snapId;
              const isDeleting = deletingSnapId === p.snapId;
              return (
                <div
                  key={p.snapId}
                  className="flex flex-wrap items-center justify-between gap-3 px-3 py-2 text-xs hover:bg-slate-800/40"
                >
                  <div className="flex items-center gap-3">
                    <span className="rounded bg-slate-800 px-2 py-0.5 font-mono font-semibold text-sky-300">
                      Snap #{p.snapSeq}
                    </span>
                    <span className="text-slate-200">
                      {new Date(p.completedAt * 1000).toLocaleString()}
                    </span>
                    <span className="rounded border border-slate-700 px-1.5 py-0.5 text-[10px] text-slate-400">
                      {p.scanMode}
                    </span>
                  </div>
                  <div className="flex items-center gap-4">
                    <span className="font-mono text-slate-300">
                      {formatBytes(p.totalAllocBytes)} · {p.totalFiles.toLocaleString()} files
                      {netDelta !== null && (
                        <span className="ml-2 text-slate-400">
                          (Net{" "}
                          <span className={netDelta >= 0 ? "text-rose-400" : "text-emerald-400"}>
                            {formatBytes(netDelta, true)}
                          </span>
                          {" · "}Abs {formatBytes(Math.abs(netDelta))})
                        </span>
                      )}
                    </span>
                    {isConfirming ? (
                      <div className="flex items-center gap-1.5">
                        <button
                          disabled={isScanning || deletingSnapId !== null}
                          onClick={() => {
                            setConfirmId(null);
                            onDeleteSnapshot(p.snapId, p.snapSeq);
                          }}
                          className="rounded bg-rose-600 px-2 py-1 text-[11px] font-semibold text-white hover:bg-rose-500 disabled:opacity-50"
                        >
                          {isDeleting ? "Deleting..." : "Confirm Delete"}
                        </button>
                        <button
                          onClick={() => setConfirmId(null)}
                          className="rounded border border-slate-700 px-2 py-1 text-[11px] text-slate-300 hover:bg-slate-800"
                        >
                          Cancel
                        </button>
                      </div>
                    ) : (
                      <button
                        disabled={isScanning || deletingSnapId !== null}
                        onClick={() => setConfirmId(p.snapId)}
                        className="rounded border border-rose-800/60 px-2.5 py-1 text-[11px] text-rose-300 hover:bg-rose-950/60 disabled:opacity-40"
                      >
                        {isDeleting ? "Deleting..." : "Delete"}
                      </button>
                    )}
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </div>
    </div>
  );
};
