import React, { useEffect, useMemo, useRef, useState } from "react";
import { HeatmapNode } from "../lib/tauriApi";
import { formatBytes, squarify } from "../lib/squarify";

interface Props {
  nodes: HeatmapNode[];
  mode: "treemap" | "heatmap";
  sizeBasis: "alloc" | "logical";
  deltaBasis: "bytes" | "percent";
  emptyMessage?: string;
  onDrillDown: (node: HeatmapNode) => void;
}

type RectNode = HeatmapNode & { id: number; value: number };

function getDelta(node: HeatmapNode, sizeBasis: "alloc" | "logical"): number {
  return sizeBasis === "alloc" ? node.deltaAlloc : node.newLogical - node.oldLogical;
}

function getPctChange(node: HeatmapNode, sizeBasis: "alloc" | "logical"): number | null {
  if (sizeBasis === "alloc") return node.pctChange;
  if (node.oldLogical <= 0) return node.newLogical > 0 ? null : 0;
  return Math.round(((node.newLogical - node.oldLogical) / node.oldLogical) * 1000) / 10;
}

function getEffectiveState(
  node: HeatmapNode,
  sizeBasis: "alloc" | "logical"
): HeatmapNode["heatmapState"] {
  if (sizeBasis === "alloc" || node.heatmapState === "ADDED" || node.heatmapState === "DELETED") {
    return node.heatmapState;
  }
  const delta = getDelta(node, sizeBasis);
  if (delta > 0) return "GREW";
  if (delta < 0) return "SHRANK";
  return "UNCHANGED";
}

function colorForNode(
  node: HeatmapNode,
  mode: "treemap" | "heatmap",
  sizeBasis: "alloc" | "logical",
  deltaBasis: "bytes" | "percent",
  maxAbsDelta: number
): { fill: string; stroke: string; hatch?: boolean } {
  if (mode === "treemap") {
    // Stable perceptual hue per folder/file name
    let hash = 0;
    for (let i = 0; i < node.name.length; i++) {
      hash = (hash * 31 + node.name.charCodeAt(i)) | 0;
    }
    const hue = Math.abs(hash) % 360;
    return {
      fill: node.isDir ? `hsl(${hue}, 42%, 28%)` : `hsl(${hue}, 38%, 36%)`,
      stroke: `hsl(${hue}, 50%, 48%)`,
    };
  }

  // Diverging Change Heatmap color scale
  const delta = getDelta(node, sizeBasis);
  const pct = getPctChange(node, sizeBasis);
  const ratio =
    deltaBasis === "percent"
      ? Math.min(1, Math.abs(pct ?? 100) / 100)
      : maxAbsDelta > 0
      ? Math.min(1, Math.log1p(Math.abs(delta)) / Math.log1p(maxAbsDelta))
      : 0;
  const alpha = 0.28 + 0.62 * ratio;

  switch (getEffectiveState(node, sizeBasis)) {
    case "ADDED":
      return { fill: `rgba(14, 165, 233, ${alpha})`, stroke: "#38bdf8" };
    case "GREW":
      return { fill: `rgba(239, 68, 68, ${alpha})`, stroke: "#f87171" };
    case "SHRANK":
      return { fill: `rgba(16, 185, 129, ${alpha})`, stroke: "#34d399" };
    case "DELETED":
      return { fill: "rgba(100, 116, 139, 0.32)", stroke: "#94a3b8", hatch: true };
    default:
      return { fill: "rgba(30, 41, 59, 0.72)", stroke: "#475569" };
  }
}

export const TreemapCanvas: React.FC<Props> = ({
  nodes,
  mode,
  sizeBasis,
  deltaBasis,
  emptyMessage,
  onDrillDown,
}) => {
  const containerRef = useRef<HTMLDivElement>(null);
  const canvasRef = useRef<HTMLCanvasElement>(null);
  const [dims, setDims] = useState({ w: 960, h: 520 });
  const [hovered, setHovered] = useState<{
    entityId: number;
    mx: number;
    my: number;
  } | null>(null);

  useEffect(() => {
    setHovered(null);
  }, [nodes, mode, sizeBasis, dims]);

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const obs = new ResizeObserver((entries) => {
      const { width, height } = entries[0].contentRect;
      if (width > 10 && height > 10) setDims({ w: Math.floor(width), h: Math.floor(height) });
    });
    obs.observe(el);
    return () => obs.disconnect();
  }, []);

  const rects = useMemo(() => {
    const inputs: RectNode[] = nodes
      .map((n) => {
        const val =
          mode === "heatmap"
            ? Math.max(
                sizeBasis === "alloc" ? n.oldAlloc : n.oldLogical,
                sizeBasis === "alloc" ? n.newAlloc : n.newLogical
              )
            : sizeBasis === "alloc"
            ? n.newAlloc
            : n.newLogical;
        return { ...n, id: n.entityId, value: val };
      })
      .filter((n) => n.value > 0);
    return squarify(inputs, 2, 2, dims.w - 4, dims.h - 4);
  }, [nodes, mode, sizeBasis, dims]);

  const maxAbsDelta = useMemo(() => {
    let maxVal = 1;
    for (const n of nodes) {
      const absDelta = Math.abs(getDelta(n, sizeBasis));
      if (absDelta > maxVal) maxVal = absDelta;
    }
    return maxVal;
  }, [nodes, sizeBasis]);

  const hoveredRect = useMemo(
    () => (hovered ? rects.find((r) => r.item.entityId === hovered.entityId) ?? null : null),
    [hovered, rects]
  );

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const dpr = window.devicePixelRatio || 1;
    canvas.width = dims.w * dpr;
    canvas.height = dims.h * dpr;
    const ctx = canvas.getContext("2d");
    if (!ctx) return;

    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, dims.w, dims.h);

    for (const r of rects) {
      const { fill, stroke, hatch } = colorForNode(r.item, mode, sizeBasis, deltaBasis, maxAbsDelta);
      const isHov = hoveredRect?.item.entityId === r.item.entityId;

      ctx.fillStyle = fill;
      ctx.fillRect(r.x + 1, r.y + 1, Math.max(0, r.w - 2), Math.max(0, r.h - 2));

      if (hatch && r.w > 8 && r.h > 8) {
        ctx.save();
        ctx.beginPath();
        ctx.rect(r.x + 1, r.y + 1, r.w - 2, r.h - 2);
        ctx.clip();
        ctx.strokeStyle = "rgba(148, 163, 184, 0.35)";
        ctx.lineWidth = 1;
        for (let d = -r.h; d < r.w + r.h; d += 10) {
          ctx.beginPath();
          ctx.moveTo(r.x + d, r.y);
          ctx.lineTo(r.x + d - r.h, r.y + r.h);
          ctx.stroke();
        }
        ctx.restore();
      }

      ctx.strokeStyle = isHov ? "#ffffff" : stroke;
      ctx.lineWidth = isHov ? 2 : 1;
      ctx.strokeRect(r.x + 1, r.y + 1, Math.max(0, r.w - 2), Math.max(0, r.h - 2));

      if (r.w > 64 && r.h > 36) {
        ctx.save();
        ctx.beginPath();
        ctx.rect(r.x + 6, r.y + 4, r.w - 12, r.h - 8);
        ctx.clip();
        ctx.fillStyle = "#f8fafc";
        ctx.font = "600 12px Inter, system-ui, sans-serif";
        ctx.fillText(
          r.item.isPartial ? `⚠ ${r.item.name}` : r.item.name,
          r.x + 8,
          r.y + 18
        );
        ctx.fillStyle = "rgba(226, 232, 240, 0.85)";
        ctx.font = "11px ui-monospace, monospace";
        const activeDelta = getDelta(r.item, sizeBasis);
        const activePct = getPctChange(r.item, sizeBasis);
        const sub =
          mode === "heatmap"
            ? deltaBasis === "percent" && activePct !== null
              ? `${activePct >= 0 ? "+" : ""}${activePct}%`
              : formatBytes(activeDelta, true)
            : formatBytes(r.item.value);
        ctx.fillText(sub, r.x + 8, r.y + 34);
        ctx.restore();
      }
    }
  }, [rects, dims, mode, sizeBasis, deltaBasis, maxAbsDelta, hoveredRect]);

  const hitTest = (mx: number, my: number) =>
    rects.find((r) => mx >= r.x && mx <= r.x + r.w && my >= r.y && my <= r.y + r.h);

  return (
    <div ref={containerRef} className="relative h-full w-full select-none overflow-hidden rounded-lg border border-slate-800 bg-slate-900">
      <canvas
        ref={canvasRef}
        style={{ width: dims.w, height: dims.h }}
        className="block cursor-pointer"
        onMouseMove={(e) => {
          const bounds = e.currentTarget.getBoundingClientRect();
          const mx = e.clientX - bounds.left;
          const my = e.clientY - bounds.top;
          const hit = hitTest(mx, my);
          setHovered(hit ? { entityId: hit.item.entityId, mx, my } : null);
        }}
        onMouseLeave={() => setHovered(null)}
        onClick={(e) => {
          const bounds = e.currentTarget.getBoundingClientRect();
          const hit = hitTest(e.clientX - bounds.left, e.clientY - bounds.top);
          if (hit && hit.item.isDir && hit.item.heatmapState !== "DELETED") {
            onDrillDown(hit.item);
          }
        }}
      />

      {rects.length === 0 && (
        <div className="pointer-events-none absolute inset-0 flex items-center justify-center p-6 text-center text-sm text-slate-400">
          {emptyMessage ?? "No sized files or directories at this level."}
        </div>
      )}

      {hovered && hoveredRect && (
        <div
          className="pointer-events-none absolute z-20 max-w-xs rounded-lg border border-slate-700 bg-slate-950/95 p-3 text-xs shadow-xl backdrop-blur"
          style={{
            left: Math.max(8, Math.min(hovered.mx + 14, dims.w - 250)),
            top: Math.max(8, Math.min(hovered.my + 14, dims.h - 130)),
          }}
        >
          <div className="font-semibold text-slate-100">{hoveredRect.item.name}</div>
          <div className="mt-1 space-y-0.5 text-slate-300">
            <div>Allocated: {formatBytes(hoveredRect.item.newAlloc)} (prev {formatBytes(hoveredRect.item.oldAlloc)})</div>
            <div>Logical: {formatBytes(hoveredRect.item.newLogical)} (prev {formatBytes(hoveredRect.item.oldLogical)})</div>
            {(() => {
              const delta = getDelta(hoveredRect.item, sizeBasis);
              const pct = getPctChange(hoveredRect.item, sizeBasis);
              return (
                <div>
                  Delta ({sizeBasis === "alloc" ? "Alloc" : "Logical"}):{" "}
                  <span className="font-mono font-semibold text-sky-300">{formatBytes(delta, true)}</span>
                  {pct !== null ? ` (${pct >= 0 ? "+" : ""}${pct}%)` : ""}
                </div>
              );
            })()}
            <div>Files: {hoveredRect.item.fileCount.toLocaleString()} · State: {getEffectiveState(hoveredRect.item, sizeBasis)}</div>
            {hoveredRect.item.isPartial && (
              <div className="text-amber-400">⚠ Partial total (inaccessible subfolders)</div>
            )}
          </div>
        </div>
      )}
    </div>
  );
};
