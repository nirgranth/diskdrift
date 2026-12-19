import React from "react";

/** Shown instead of the app when the page is opened outside the Tauri desktop window. */
export const DesktopAppRequired: React.FC = () => (
  <main className="flex h-screen flex-col items-center justify-center gap-3 bg-slate-950 p-6 text-center text-slate-100">
    <h1 className="text-xl font-bold tracking-tight text-sky-400">
      DiskDrift desktop app required
    </h1>
    <p className="max-w-md text-sm text-slate-300">
      DiskDrift reads your drives through its Windows desktop app, so it cannot run in a
      web browser. Open the installed DiskDrift app to scan drives and compare snapshots.
    </p>
  </main>
);
