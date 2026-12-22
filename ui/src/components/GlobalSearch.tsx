import React, { useEffect, useRef, useState } from "react";
import { api, SearchHit } from "../lib/tauriApi";
import { formatBytes } from "../lib/squarify";

interface Props {
  volumeId: number;
  currentSeq: number;
}

export const GlobalSearch: React.FC<Props> = ({ volumeId, currentSeq }) => {
  const [query, setQuery] = useState("");
  const [allHistory, setAllHistory] = useState(true);
  const [extFilter, setExtFilter] = useState("");
  const [minMiB, setMinMiB] = useState(0);
  const [results, setResults] = useState<SearchHit[]>([]);
  const [loadedKey, setLoadedKey] = useState("");
  const [loadedContextKey, setLoadedContextKey] = useState("");
  const [open, setOpen] = useState(false);
  const containerRef = useRef<HTMLDivElement>(null);
  const inputRef = useRef<HTMLInputElement>(null);
  const openRef = useRef(open);

  const contextKey = `${volumeId}:${allHistory ? "all" : currentSeq}`;
  const requestKey = `${contextKey}:${query.trim()}:${extFilter.trim()}:${minMiB}`;
  const isStale = query.trim().length > 0 && loadedKey !== requestKey;
  const visibleResults = loadedContextKey === contextKey ? results : [];

  useEffect(() => {
    openRef.current = open;
  }, [open]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        inputRef.current?.focus();
        setOpen(true);
      } else if (e.key === "Escape") {
        setOpen(false);
      }
    };
    const onMouseDown = (e: MouseEvent) => {
      if (containerRef.current && !containerRef.current.contains(e.target as Node)) {
        setOpen(false);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    window.addEventListener("mousedown", onMouseDown);
    return () => {
      window.removeEventListener("keydown", onKeyDown);
      window.removeEventListener("mousedown", onMouseDown);
    };
  }, []);

  useEffect(() => {
    const trimmed = query.trim();
    if (!trimmed) {
      setResults([]);
      setLoadedKey("");
      setLoadedContextKey(contextKey);
      return;
    }
    let cancelled = false;
    const timer = setTimeout(() => {
      api
        .searchInventory(
          volumeId,
          trimmed,
          allHistory ? null : currentSeq,
          extFilter.trim() || null,
          minMiB * 1024 * 1024,
          60
        )
        .then((hits) => {
          if (!cancelled) {
            setResults(hits);
            setLoadedKey(requestKey);
            setLoadedContextKey(contextKey);
            if (openRef.current || document.activeElement === inputRef.current) {
              setOpen(true);
            }
          }
        })
        .catch(() => {
          if (!cancelled) {
            setResults([]);
            setLoadedKey(requestKey);
            setLoadedContextKey(contextKey);
          }
        });
    }, 180);
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [volumeId, query, allHistory, currentSeq, extFilter, minMiB, contextKey, requestKey]);

  return (
    <div ref={containerRef} className="relative w-80 lg:w-96">
      <input
        ref={inputRef}
        type="text"
        value={query}
        onFocus={() => query.trim() && setOpen(true)}
        onChange={(e) => setQuery(e.target.value)}
        placeholder="Search files across history... (Ctrl+K)"
        className="w-full rounded-md border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-100 placeholder-slate-500 focus:border-sky-500 focus:outline-none"
      />

      {open && query.trim().length > 0 && (
        <div className="absolute left-0 right-0 top-10 z-40 overflow-hidden rounded-lg border border-slate-700 bg-slate-900 shadow-2xl">
          <div className="flex flex-wrap items-center gap-2 border-b border-slate-800 bg-slate-950/70 px-3 py-2 text-[11px] text-slate-300">
            <label className="flex cursor-pointer items-center gap-1.5">
              <input
                type="checkbox"
                checked={allHistory}
                onChange={(e) => setAllHistory(e.target.checked)}
                className="accent-sky-500"
              />
              All snapshots
            </label>
            <input
              type="text"
              value={extFilter}
              onChange={(e) => setExtFilter(e.target.value)}
              placeholder="ext (e.g. vhdx)"
              className="w-24 rounded border border-slate-700 bg-slate-900 px-1.5 py-0.5 text-[11px] text-slate-200"
            />
            <select
              value={minMiB}
              onChange={(e) => setMinMiB(Number(e.target.value))}
              className="rounded border border-slate-700 bg-slate-900 px-1.5 py-0.5 text-[11px] text-slate-200"
            >
              <option value={0}>Any size</option>
              <option value={10}>≥ 10 MiB</option>
              <option value={100}>≥ 100 MiB</option>
              <option value={1024}>≥ 1 GiB</option>
            </select>
            <button
              onClick={() => setOpen(false)}
              className="ml-auto text-slate-400 hover:text-slate-200"
            >
              ✕
            </button>
          </div>

          <div className="max-h-80 overflow-auto divide-y divide-slate-800/70">
            {isStale ? (
              <div className="p-4 text-center text-xs text-slate-400">
                Searching...
              </div>
            ) : visibleResults.length === 0 ? (
              <div className="p-4 text-center text-xs text-slate-400">
                No matching files found.
              </div>
            ) : (
              visibleResults.map((hit, idx) => (
                <div
                  key={`${hit.entityId}-${hit.validFromSeq}-${idx}`}
                  onClick={() =>
                    !isStale &&
                    !hit.validToSeq &&
                    api.revealEntityInExplorer(hit.entityId, Math.max(currentSeq, hit.validFromSeq))
                  }
                  className="flex cursor-pointer items-center justify-between gap-2 px-3 py-2 text-xs hover:bg-slate-800/70"
                >
                  <div className="min-w-0">
                    <div className="truncate font-medium text-slate-100">{hit.name}</div>
                    <div className="text-[10px] text-slate-400">
                      {hit.isDir ? "DIR" : hit.category.toUpperCase()} · Snap #{hit.validFromSeq}
                      {hit.validToSeq ? ` → #${hit.validToSeq} (historical)` : " → current"}
                    </div>
                  </div>
                  <div className="shrink-0 font-mono text-sky-300">
                    {formatBytes(hit.allocSize)}
                  </div>
                </div>
              ))
            )}
          </div>
        </div>
      )}
    </div>
  );
};
