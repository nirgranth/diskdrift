import React from "react";
import ReactDOM from "react-dom/client";
import { isTauri } from "@tauri-apps/api/core";
import { App } from "./App";
import { DesktopAppRequired } from "./components/DesktopAppRequired";
import "./index.css";

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    {isTauri() ? <App /> : <DesktopAppRequired />}
  </React.StrictMode>
);
