// CSP (manifest.json script-src hash) blocks the inline React Refresh preamble Vite injects
// into index.html — load it as a same-origin module instead.
import "@vitejs/plugin-react/preamble";

import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import React from "react";
import ReactDOM from "react-dom/client";
import ReactModal from "react-modal";
import App from "./App.tsx";
import { appQueryDefaultOptions } from "./queryClientDefaults";

import "./style.css";

// Suppress React 18 warnings from @cognite/cogs.js (built for React 19)
if (import.meta.env.DEV) {
  const originalWarn = console.warn;
  console.warn = (...args: unknown[]) => {
    const message = args[0] != null ? String(args[0]) : "";
    if (
      message.includes("onPointerEnterCapture") ||
      message.includes("onPointerLeaveCapture") ||
      message.includes("Unknown event handler property")
    ) {
      return;
    }
    originalWarn.apply(console, args);
  };
}

const queryClient = new QueryClient({
  defaultOptions: appQueryDefaultOptions,
});

const rootElement = document.getElementById("root");
/** cogs.js Modal wraps react-modal; setAppElement lives on react-modal, not on the Cognite Modal wrapper */
if (rootElement) {
  ReactModal.setAppElement(rootElement);
}

/**
 * Layer 2 of the never-blank design (see index.html watchdog for Layer 0/1): if a lazily
 * loaded chunk fails to fetch/parse (e.g. a stalled/truncated asset — the same failure mode
 * that caused the white-screen incident), Vite fires this event instead of throwing into
 * React. Reload once (session-guarded, matching the inline watchdog's reload key) so the
 * failed chunk is re-requested; a repeat failure lets the ErrorBoundary/watchdog take over
 * instead of looping.
 */
window.addEventListener("vite:preloadError", (event) => {
  event.preventDefault();
  const RELOAD_GUARD_KEY = "__blueprint_boot_reload_attempted__";
  try {
    if (!sessionStorage.getItem(RELOAD_GUARD_KEY)) {
      sessionStorage.setItem(RELOAD_GUARD_KEY, "1");
      window.location.reload();
    }
  } catch {
    // sessionStorage unavailable — nothing else safe to do here; the boot watchdog's
    // timeout/error handlers remain as a fallback.
  }
});

ReactDOM.createRoot(rootElement!).render(
  <React.StrictMode>
    <QueryClientProvider client={queryClient}>
      <App />
    </QueryClientProvider>
  </React.StrictMode>
);

// Tell the inline boot watchdog (index.html) that React mounted successfully, so it stops
// watching for boot failures and clears the reload guard for future sessions.
window.__markAppBooted?.();
