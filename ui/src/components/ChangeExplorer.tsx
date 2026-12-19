import React, { useMemo, useRef, useState } from "react";
import { useVirtualizer } from "@tanstack/react-virtual";
import { api, DiffRow } from "../lib/tauriApi";
import { formatBytes } from "../lib/squarify";

interface Props {
  rows: DiffRow[];
  targetSeq: number;
}

const BADGE_STYLE: Record<string, string> = {
  ADDED: "bg-sky-500/20 text-sky-300 border-sky-500/40",
  DELETED: "bg-slate-600/30 text-slate-300 border-slate-500/40",
  SIZE_INCREASED: "bg-rose-500/20 text-rose-300 border-rose-500/40",
  SIZE_DECREASED: "bg-emerald-500/20 text-emerald-300 border-emerald-500/40",
  MOVED: "bg-violet-500/20 text-violet-300 border-violet-500/40",
  RENAMED: "bg-amber-500/20 text-amber-300 border-amber-500/40",
  RENAMED_AND_MOVED: "bg-fuchsia-500/20 text-fuchsia-300 border-fuchsia-500/40",
  MODIFIED_META: "bg-slate-700/40 text-slate-300 border-slate-600",
};

export const ChangeExplorer: React.FC<Props> = ({ rows, targetSeq }) => {
  const [search, setSearch] = useState("");
  const [typeFilter, setTypeFilter] = useState("ALL");
  const [sortBy, setSortBy] = useState<"absDelta" | "largestAdd" | "largestDel">("absDelta");

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase();
    const list = rows.filter((r) => {
      if (typeFilter !== "ALL" && r.changeType !== typeFilter) return false;
      if (q) {
        const hay = `${r.oldName ?? ""} ${r.newName ?? ""}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
    return [...list].sort((a, b) => {
      if (sortBy === "largestAdd") return b.deltaAlloc - a.deltaAlloc;
      if (sortBy === "largestDel") return a.deltaAlloc - b.deltaAlloc;
      return Math.abs(b.deltaAlloc) - Math.abs(a.deltaAlloc);
    });
  }, [rows, search, typeFilter, sortBy]);

  const parentRef = useRef<HTMLDivElement>(null);
  const virtualizer = useVirtualizer({
    count: filtered.length,
    getScrollElement: () => parentRef.current,
    estimateSize: () => 40,
    overscan: 12,
  });

  return (
    <div className="flex h-full flex-col gap-3">
      <div className="flex flex-wrap items-center gap-3 rounded-lg border border-slate-800 bg-slate-900 p-3 text-sm">
        <input
          type="text"
          placeholder="Filter by filename or path..."
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          className="w-64 rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-slate-100 placeholder-slate-500 focus:border-sky-500 focus:outline-none"
        />
        <select
          value={typeFilter}
          onChange={(e) => setTypeFilter(e.target.value)}
          className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-slate-100"
        >
          <option value="ALL">All Change Types</option>
          <option value="ADDED">Added</option>
          <option value="DELETED">Deleted</option>
          <option value="SIZE_INCREASED">Size Increased</option>
          <option value="SIZE_DECREASED">Size Decreased</option>
          <option value="MOVED">Moved</option>
          <option value="RENAMED">Renamed</option>
          <option value="RENAMED_AND_MOVED">Renamed &amp; Moved</option>
          <option value="MODIFIED_META">Metadata Only</option>
        </select>
        <select
          value={sortBy}
          onChange={(e) => setSortBy(e.target.value as any)}
          className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-slate-100"
        >
          <option value="absDelta">Sort: Largest |Delta|</option>
          <option value="largestAdd">Sort: Largest Increase</option>
          <option value="largestDel">Sort: Largest Decrease</option>
        </select>
        <span className="ml-auto text-xs text-slate-400">
          Showing {filtered.length.toLocaleString()} events
        </span>
      </div>

      <div className="flex min-h-0 flex-1 flex-col overflow-hidden rounded-lg border border-slate-800 bg-slate-900">
        <div className="grid grid-cols-12 border-b border-slate-800 bg-slate-950/70 px-3 py-2 text-xs font-semibold uppercase tracking-wide text-slate-400">
          <div className="col-span-2">Change</div>
          <div className="col-span-4">Name / Transition</div>
          <div className="col-span-2 text-right">Prev Size</div>
          <div className="col-span-2 text-right">Curr Size</div>
          <div className="col-span-1 text-right">Delta</div>
          <div className="col-span-1 text-right">Match</div>
        </div>

        <div ref={parentRef} className="flex-1 overflow-auto">
          <div style={{ height: `${virtualizer.getTotalSize()}px`, position: "relative" }}>
            {virtualizer.getVirtualItems().map((vRow) => {
              const r = filtered[vRow.index];
              const label =
                r.oldName && r.newName && r.oldName !== r.newName
                  ? `${r.oldName} → ${r.newName}`
                  : r.newName ?? r.oldName ?? "(unnamed)";
              return (
                <div
                  key={vRow.key}
                  onClick={() => r.changeType !== 'DELETED' && api.revealEntityInExplorer(r.entityId, targetSeq)}
                  style={{
                    position: "absolute",
                    top: 0,
                    left: 0,
                    width: "100%",
                    height: `${vRow.size}px`,
                    transform: `translateY(${vRow.start}px)`,
                  }}
                  className="grid cursor-pointer grid-cols-12 items-center border-b border-slate-800/60 px-3 text-xs hover:bg-slate-800/50"
                >
                  <div className="col-span-2">
                    <span className={`inline-block rounded border px-1.5 py-0.5 text-[10px] font-semibold ${BADGE_STYLE[r.changeType] ?? "border-slate-700 text-slate-300"}`}>
                      {r.changeType}
                    </span>
                  </div>
                  <div className="col-span-4 truncate font-medium text-slate-100" title={label}>
                    {label}
                  </div>
                  <div className="col-span-2 text-right font-mono text-slate-400">
                    {formatBytes(r.oldAllocSize)}
                  </div>
                  <div className="col-span-2 text-right font-mono text-slate-200">
                    {formatBytes(r.newAllocSize)}
                  </div>
                  <div className={`col-span-1 text-right font-mono font-semibold ${r.deltaAlloc > 0 ? "text-rose-400" : r.deltaAlloc < 0 ? "text-emerald-400" : "text-slate-400"}`}>
                    {formatBytes(r.deltaAlloc, true)}
                  </div>
                  <div className="col-span-1 text-right text-[10px] text-slate-400">
                    {r.confidence}
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      </div>
    </div>
  );
};
