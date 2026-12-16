/**
 * Bootstrap watchdog (Layer 0 of the never-blank design). Runs independently of the app's
 * module graph, so it still works even if the main bundle stalls/truncates mid-download and
 * never executes. Responsibilities:
 *   1. Track whether React actually mounted (window.__APP_BOOTED__, set from src/main.tsx).
 *   2. Catch uncaught errors/parse failures during the boot window and, on first failure in
 *      this session, auto-reload once (re-requests the stalled asset). On a repeat failure,
 *      show a visible Reload panel instead of looping.
 *   3. After a timeout with no boot signal, do the same (handles silent stalls with no error
 *      event at all).
 *
 * This is a plain, dependency-free script loaded as a same-origin external file (NOT inlined
 * in index.html): app-hosting's Content-Security-Policy only allow-lists a small, fixed set of
 * inline-script hashes (added elsewhere in the toolchain), so a new inline <script> here would
 * be silently blocked by the browser ("script-src ... hash required") and never run — the
 * exact opposite of what a never-blank safety net needs. An external file under `script-src
 * 'self'` needs no hash at all.
 */
(() => {
  const BOOT_TIMEOUT_MS = 20000;
  const RELOAD_GUARD_KEY = "__blueprint_boot_reload_attempted__";

  window.__APP_BOOTED__ = false;
  window.__markAppBooted = () => {
    window.__APP_BOOTED__ = true;
    try {
      sessionStorage.removeItem(RELOAD_GUARD_KEY);
    } catch (_e) {
      /* sessionStorage unavailable; not critical */
    }
  };

  function reloadOnce() {
    try {
      if (!sessionStorage.getItem(RELOAD_GUARD_KEY)) {
        sessionStorage.setItem(RELOAD_GUARD_KEY, "1");
        window.location.reload();
        return true;
      }
    } catch (_e) {
      /* sessionStorage unavailable; fall through to visible recovery UI */
    }
    return false;
  }

  function showRecovery(message) {
    if (window.__APP_BOOTED__) return;
    const root = document.getElementById("root");
    if (!root) return;
    const safeMessage = String(message || "The app is taking longer than expected to load.").slice(
      0,
      300
    );
    // Built with DOM calls and textContent: the message can contain text from an error or a
    // failing URL, so it must never be parsed as HTML.
    const panel = document.createElement("div");
    panel.style.cssText =
      "display:flex;height:100vh;flex-direction:column;align-items:center;justify-content:center;gap:16px;font-family:Inter,system-ui,-apple-system,sans-serif;text-align:center;padding:24px;";
    const text = document.createElement("p");
    text.style.cssText = "margin:0;color:#6b7280;max-width:480px;font-size:14px;";
    text.textContent = safeMessage;
    const btn = document.createElement("button");
    btn.id = "__blueprint_reload_btn";
    btn.style.cssText =
      "padding:8px 20px;border-radius:6px;border:1px solid #d1d5db;background:#111827;color:#fff;cursor:pointer;font-size:14px;";
    btn.textContent = "Reload";
    btn.addEventListener("click", () => {
      window.location.reload();
    });
    panel.append(text, btn);
    root.replaceChildren(panel);
  }

  function handleBootFailure(message) {
    if (window.__APP_BOOTED__) return;
    if (!reloadOnce()) {
      showRecovery(message);
    }
  }

  // Capture phase: a script or stylesheet that fails to load fires `error` on its own element
  // and does not bubble up to window.
  window.addEventListener(
    "error",
    (event) => {
      const target = event?.target;
      // An element (nodeType 1) means a resource failed to load; anything else is a script error.
      if (target && target.nodeType === 1) {
        const tag = target.tagName;
        const isStylesheet =
          tag === "LINK" && (target.rel === "stylesheet" || target.rel === "modulepreload");
        if (tag === "SCRIPT" || isStylesheet) {
          const url = target.src || target.href || "unknown";
          handleBootFailure(`Failed to load ${url}. Click Reload to try again.`);
        }
        return;
      }
      const message = event?.message || "Failed to load the app.";
      handleBootFailure(`Failed to load: ${message}. Click Reload to try again.`);
    },
    true
  );

  window.addEventListener("unhandledrejection", (event) => {
    const reason =
      (event?.reason && (event.reason.message || String(event.reason))) || "Unknown error";
    handleBootFailure(`Failed to load: ${reason}. Click Reload to try again.`);
  });

  setTimeout(() => {
    handleBootFailure(
      `Still loading after ${Math.round(BOOT_TIMEOUT_MS / 1000)}s. Click Reload to try again.`
    );
  }, BOOT_TIMEOUT_MS);
})();
